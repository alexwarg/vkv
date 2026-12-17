# Design note: a generic endpoint behind one transport trait

Status: third version, implemented for 0.2.0 (unreleased), folded into the transport and
TLS commits (Change-Ids I6565315c73a8a8761cea3f8120f4ccfbf463229c and
Ibdecc2c539e552704a9ac3e5aa083541fa8dd2f2); kTLS (step 5) in its own commit before the
version bump (Change-Id Ia9a581bc999f45b5faa58dd7debd94189ae5cb53), measured. See "As built"
for where the code differs from this note.

History of this note:

1. Sans-IO `seal`/`open` as the layer boundary: rules out kernel TLS (and NIC offload,
   zero-copy sends), because after the handshake those need the socket itself.
2. Session halves that own their I/O, dispatched by an enum: static, but a closed set with
   `cfg` arms.
3. (this version) Session halves that own their I/O, behind poll-based `dyn` traits: no
   allocation per message, an open set, no `cfg` arms in the session code, and sends that
   are safe to cancel.

## Why

vkv-net 0.2 has three layers (byte stream, security, session), but dispatches on them with
enums spread over several files:

- `Transport` = `Net(Arc<Endpoint>)` | `Tls(Arc<TlsEndpoint>)` | `Custom(Arc<dyn SessionTransport>)`
- `Sender` / `Receiver` = `Noise` | `Tls` | `Custom(Box<dyn MsgSender / MsgReceiver>)`
- `Stream` = `Tcp` | `Custom(Box<dyn AsyncStream>)`

What this costs:

- **Every security layer is an arm in several enums**, each behind a `cfg` (`noise`, `tls`):
  `session.rs`, `transport.rs`, `lib.rs`.
- **Two concepts for one thing.** An application's own transport (`SessionTransport`,
  `MsgSender`, `MsgReceiver`) is not a peer of the built-in ones; it is a third arm.
- **`Endpoint` (Noise) and `TlsEndpoint` duplicate the endpoint**: construction, `connect`,
  `listen`, `status`, the halves. Only the handshake and the framing differ.
- **TLS halves share a `TlsStream` behind a mutex locked per poll**, because tokio-rustls does
  not split a stream into independent halves.
- **Status shows one transport per node**, even when Raft and multi-master use different ones.
- **Cancellation** (to check): a `send` cancelled in the middle of an async `write_all` may
  send only part of a frame, which breaks the session.

## Goal

- One trait that vkv-raft, vkv-mm and `Node` use: `dyn Transport`. Built-in and application
  transports implement it alike.
- Built-in endpoints are made from parts: a byte stream (`Network`) and a security layer
  (`Security`), with the shared parts (gate, limits, accept loop, stats) written once.
- No allocation per message for the built-in layers. A few vtable calls per message are fine.
- Room for layers that need the socket after the handshake: **kernel TLS** first.
- A `send` that is cancelled never leaves a partial frame.
- Wire formats unchanged: Noise byte-identical, TLS as in 0.2; kTLS has TLS's wire format.

## The layers

```
           dyn Transport                       <- vkv-raft, vkv-mm, Node: Arc<dyn Transport>
               |
   Endpoint<S: Security>   (or an application's own Transport impl)
     |-- Gate: handshake limits, accept loop, stats       (shared, as today)
     |-- Network: TCP | Arc<dyn Network>                  (L1)
     `-- S: Noise | Tls  (Tls with kTLS where possible)   (L2: handshake, then the halves)
               |
   Session { peer, Sender, Receiver }                     (L3: concrete, over dyn halves)
     Sender   = Mutex<Box<dyn SendHalf>>
     Receiver = Box<dyn RecvHalf>
```

### L1: byte streams (as today)

`Network` stays the application's hook (Unix sockets, proxies, `MemNetwork`).
`Stream = Tcp(TcpStream) | Custom(Box<dyn AsyncStream>)`: a custom stream costs a vtable call
per poll, no allocation. kTLS needs the `Tcp` arm (a real socket); over a custom stream the
TLS layer stays in userspace.

Making the endpoint generic over the network too (`Endpoint<N, S>`) gains nothing measurable
(a vtable call next to a syscall) and multiplies the instantiations.

### L2: security, owning its I/O after the handshake

```rust
/// A security layer: the handshake, then the halves of the session, which own their I/O.
pub trait Security: Send + Sync + 'static {
    /// The handshake over `stream`, once per session. Returns the session halves.
    fn connect(&self, stream: Stream, peer: &str, ctx: &SessionCtx)
        -> impl Future<Output = Result<Halves, HandshakeFailure>> + Send;
    fn accept(&self, stream: Stream, from: &str, ctx: &SessionCtx)
        -> impl Future<Output = Result<Halves, HandshakeFailure>> + Send;

    fn kind(&self) -> &'static str;              // "noise", "tls"
    fn identity(&self) -> Option<String>;        // fingerprint, pin
}

pub struct Halves {
    pub peer: Peer,
    pub tx: Box<dyn SendHalf>,
    pub rx: Box<dyn RecvHalf>,
}
```

- `Security` is never used as `dyn`, so `impl Future` in the trait is fine.
- The stream is moved into the layer: after the handshake it belongs to the halves. That is
  what lets kTLS configure the socket, and what Noise and userspace TLS do today.
- `SessionCtx` carries what the halves share with the endpoint: `NetConfig` (rekey policy,
  `max_message`, session age) and the stats.

### L3: poll-based halves behind `dyn`

```rust
/// The sending half of a session. Called under the sender's lock, one message at a time.
pub trait SendHalf: Send + 'static {
    /// Frames `msg` on `channel` into the half's buffer, encrypting it if the layer does
    /// (Noise, userspace TLS), with a rekey or KeyUpdate first when it is due. Synchronous.
    fn start_send(&mut self, channel: u8, msg: &[u8]) -> Result<()>;
    /// Writes what is buffered: `write`, or `sendmsg` with a control message (kTLS).
    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>>;
    /// Writes the closing record (close_notify, a last frame) and shuts the stream down.
    fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>>;
}

/// The receiving half of a session.
pub trait RecvHalf: Send + 'static {
    /// The next whole message: `(channel, payload)`.
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<(u8, Bytes)>>;
}

pub struct Sender(tokio::sync::Mutex<Box<dyn SendHalf>>);   // one allocation per session
pub struct Receiver(Box<dyn RecvHalf>);

impl Sender {
    pub async fn send(&self, channel: u8, msg: &[u8]) -> Result<()> {
        let mut half = self.0.lock().await;
        half.start_send(channel, msg)?;
        std::future::poll_fn(|cx| half.poll_flush(cx)).await   // a concrete future: no box
    }
    pub async fn shutdown(&self) -> Result<()> {
        let mut half = self.0.lock().await;
        std::future::poll_fn(|cx| half.poll_close(cx)).await
    }
}

impl Receiver {
    pub async fn recv(&mut self) -> Result<(u8, Bytes)> {
        std::future::poll_fn(|cx| self.0.poll_recv(cx)).await
    }
}
```

- **No allocation per message.** The futures are those of the concrete `Sender`/`Receiver`;
  only the calls go through the vtable: `start_send` once, `poll_flush` once per poll
  (usually once), `poll_recv` once per poll. Each is a well-predicted indirect call.
- **Safe to cancel.** If a `send` is dropped while flushing, the unwritten rest stays in the
  half's buffer, and the next `start_send` appends behind it; the next flush writes the rest
  first. A frame is never cut. A cancelled `recv` loses nothing either: the bytes stay in the
  half's receive buffer. After an I/O error the half is closed for good.
- **An open set.** An application's security layer, or its whole sessions (QUIC, an
  in-process router), implement the same two traits. There is no separate `Custom` arm and
  no `cfg` in `session.rs`.
- **Async-only implementations** (a library that offers only `async fn send`) need a small
  adapter that boxes their futures: the allocation per message is then theirs, as with
  `Custom` today. vkv-net ships the adapter (`AsyncHalves::new(send_fn, recv_fn)`).
- `Sender` and `Receiver` are one pointer each, not the size of the largest variant.

### Inside the built-in halves

All the heavy work is synchronous in `start_send`; `poll_flush` and `poll_recv` are short
loops over a buffer:

```rust
struct Framed<C> {            // C: NoiseCodec | TlsCodec; implements SendHalf / RecvHalf
    codec: C,
    io: WriteHalf,             // or ReadHalf for the receiving side
    buf: BytesMut,             // sealed frames not yet written / bytes not yet opened
}
// start_send: codec.seal(channel, msg, &mut buf)     (rekey first if due)
// poll_flush: while !buf.is_empty() { n = ready!(io.poll_write(cx, &buf))?; buf.advance(n) }
// poll_recv:  loop { if let Some(m) = codec.open(&mut buf)? { return Ready(Ok(m)) }
//                    ready!(io.poll_read_buf(cx, &mut buf))? }
```

- **Noise** works this way already: `NoiseWriter` encrypts into a buffer.
- **Userspace TLS** on `rustls::Connection` directly (rustls is sans-IO; tokio-rustls is only
  its I/O adapter): `writer()` + `write_tls(buf)` to seal, `read_tls` +
  `process_new_packets()` + `reader()` to open. Both directions share one `Connection`, held
  in a `parking_lot::Mutex` only during the synchronous seal and open, never across an await.
  That replaces today's lock per poll. Records that rustls produces while receiving (a
  KeyUpdate reply, an alert) are written by the sending half at its next flush; a flag in the
  shared state makes the receiving half wake the sender when such bytes are pending.
  Alternative: tokio-rustls for the handshake only, then `into_inner()` for the bare
  `Connection`.
- **Rekeying** happens in `start_send`: Noise appends its rekey frame, TLS calls
  `refresh_traffic_keys` before sealing; the policy (time, message count) comes from
  `SessionCtx`, so all layers share it.

The codecs are private; the public boundary is `SendHalf`/`RecvHalf`.

### kTLS: an option of the TLS layer

After a userspace TLS 1.3 handshake (rustls, as for `Tls`), the traffic secrets go into the
socket, and the kernel does the record layer.

**Setup (in `Tls::connect` / `accept`, when the stream is `Tcp` and kTLS is on):**

1. Handshake with rustls as today, with `enable_secret_extraction = true` in the configs.
2. `setsockopt(SOL_TCP, TCP_ULP, "tls")`, then `TLS_TX` and `TLS_RX` with the cipher, keys,
   IVs and sequence numbers from `dangerous_extract_secrets()`.
3. Anything rustls already read past the handshake (buffered records) goes into the receiving
   half's buffer first.
4. If any step fails (no `tls` module, a cipher the kernel lacks), fall back to userspace TLS
   on the same `Connection`, before the first message. The `ktls` crate does steps 1-3 for
   tokio-rustls and can be used or followed.

**The halves (`KtlsTx`, `KtlsRx`), implementing `SendHalf`/`RecvHalf`:**

- `start_send`: frame `[channel u8][len u32 BE][body]` into the buffer, as plaintext; if a key
  update is due, queue the KeyUpdate record first.
- `poll_flush`: write the plaintext; the kernel splits and encrypts records. A queued
  KeyUpdate goes out with `sendmsg` and the record-type control message
  (`TLS_SET_RECORD_TYPE`), then the new key is installed with `TLS_TX`. Uses tokio's
  `poll_write_ready` + `try_io` on the socket for `sendmsg`.
- `poll_recv`: read plaintext, parse the frames. A record that is not application data
  arrives with a control message (`TLS_GET_RECORD_TYPE` via `recvmsg`):
  - alert, close_notify: close the session,
  - KeyUpdate from the peer: install the new receive key (`TLS_RX` again); if the peer asked
    for an update, set a flag that the sending half reads at its next `start_send` (and wake
    it),
  - anything else (no session tickets are sent, so none are expected): close the session.
- The halves are independent: the kernel keeps both directions, so nothing but the
  update flag is shared.
- The KeyUpdate key schedule (HKDF-Expand-Label "traffic upd") is computed outside rustls,
  from the extracted secrets, with the provider's HKDF.
- Kernels without KeyUpdate support for kTLS: no rekeying by message count; the session age
  limit (`max_session_age`) forces a new handshake instead. The half learns this when
  installing a new key fails, and switches to session age for that session.

**Limits:** TCP only (not `Network` streams, not Unix sockets); TLS 1.3 with AES-GCM or
ChaCha20-Poly1305 and kernel support for the chosen cipher; Linux only (`cfg(target_os =
"linux")`, a feature `ktls`). Status reports `tls` as kind and counts kTLS sessions apart
(`ktls_sessions`), so operators see whether the kernel path is taken.

**What it may gain:** one copy less per message (no plaintext buffer in userspace for the
encryption), `sendfile`/`splice` and NIC TLS offload in principle. The crypto costs the same in
the kernel. For vkv's messages (mostly 64 B to 16 KB) the gain is open: measure before making
it a default. Instruction counts do not show kernel work, so this needs timed runs.

### The transport trait

```rust
pub trait Transport: Send + Sync + 'static {
    fn name(&self) -> &str;
    fn connect<'a>(&'a self, addr: &'a str, peer: &'a str) -> BoxFuture<'a, Result<Session>>;
    fn listen<'a>(&'a self, addr: &'a str) -> BoxFuture<'a, Result<Listener>>;
    fn status(&self) -> TransportStatus;
}

pub struct Endpoint<S: Security> { name: String, security: S, gate: Gate /* net, config, stats */ }
impl<S: Security> Transport for Endpoint<S> { ... }

pub type NoiseEndpoint = Endpoint<Noise>;     // cfg(feature = "noise")
pub type TlsEndpoint = Endpoint<Tls>;         // cfg(feature = "tls"); kTLS is a Tls option
```

- `connect` / `listen` box their futures: once per session or listener, not per message.
- `Listener` stays as it is (an `mpsc` of sessions fed by the gate's accept loop).
- An application's whole transport implements `Transport` and builds its `Session`s from its
  own `SendHalf`/`RecvHalf` (or the async adapter).
- vkv takes `Arc<dyn Transport>` in `RaftTransport::net` and `MmSetup::new`; `impl Into` keeps
  `Arc<NoiseEndpoint>` and `Arc<TlsEndpoint>` working at the call sites.
- `TlsEndpoint::reconfigure` stays, as an inherent method of `Endpoint<Tls>`.
- `TransportStatus { kind, identity, sessions_opened, ... }` from the gate's stats and
  `S::kind` / `S::identity`. A node with two transports (Raft, MM) reports both.

## What goes away

- The enums `Transport`, `SenderKind`, `ReceiverKind`; every `cfg` arm in `session.rs` and
  `transport.rs`; the `From` impls of the old `Transport`.
- `SessionTransport`, `MsgSender`, `MsgReceiver` (replaced by `Transport`, `SendHalf`,
  `RecvHalf` and the async adapter).
- The duplicated endpoint code of Noise and TLS.
- The `Shared(Mutex<TlsStream>)` split of TLS; tokio-rustls, if the handshake drives the
  `Connection` directly.
- `cfg(feature = ...)` remains only on the `Security` impls, their type aliases and the
  re-exports.

## Costs

| | today (enums) | proposed (dyn halves) |
|---|---|---|
| Noise / TLS / kTLS send | no allocation, enum dispatch | no allocation, 2 vtable calls (`start_send`, `poll_flush`) |
| Noise / TLS / kTLS receive | no allocation, enum dispatch | no allocation, 1 vtable call per poll |
| an application's async-only sessions | one boxed future per send and receive | the same (adapter) |
| an application's poll-based halves | (not possible) | no allocation |
| connect, accept, listen | boxed futures | boxed futures |
| per session | the halves inline in the enums | one box per half |

Calls per message: a well-predicted indirect call is about 1 ns. For scale (instruction
counts, vkv-bench, 2026-12-16): a vkv-mm write is about 24k instructions with 64 B values, 57k
with 16 KB values (encryption); a Raft write about 550k. The vtable calls are under 0.1 % of
that. Lost inlining does not matter: `start_send` encrypts the whole message anyway.

Comprehension: `Security`, `SendHalf`/`RecvHalf` and `Transport`, plus `Network`. Poll-based
code is less familiar than `async fn`, but here it stays small: the work is synchronous in
`start_send`, and the poll functions only move bytes between a buffer and the stream.

## Alternatives considered

- **A. Generic sessions, erased at the consumer** (`Sender<S>`, `Driver<T>` in vkv-mm, the
  Raft network generic; `Node` holds `Arc<dyn MmDriver>`). All static, but the type
  parameter runs through vkv-mm and vkv-raft, which compile once per layer and read worse.
  Rejected: the readability cost buys an unmeasurable gain.
- **B. A task per session, channels at the edge.** `Endpoint<S>` spawns a writer and a reader
  task per session (tokio tasks); the consumer sees channel ends. Costs a channel hop, a task
  wakeup and an owned `Bytes` per message; gains coalescing of messages from several callers
  into one write and no mutex between concurrent senders. A throughput design of its own;
  worth measuring separately. It composes with this design (the task would drive a `SendHalf`).
- **C. Enum dispatch over the halves** (the second version): static and inlinable, but a
  closed set with an extra `Custom` arm and `cfg` arms in the `match`es. Same cost per
  message within a few ns; kept as the fallback if the vtable calls ever show up in
  measurements.
- **D. A default type parameter** (`Sender<S = Dyn>`): the consumers use the default, so the
  `dyn` is back where it matters. Rejected.
- **E. The layer chosen at compile time by features** (`type Active = Noise`): no runtime
  choice with both features on; contradicts "the application decides". Rejected.
- **F. Sans-IO at the layer boundary** (`seal` / `open` behind `dyn`, the first version): the
  layer never sees the socket after the handshake: no kTLS, no NIC offload, no
  `MSG_ZEROCOPY`. Rejected as the boundary; kept as a technique inside Noise and userspace
  TLS.
- **G. Async `dyn` halves** (`async fn send` in a `dyn` trait, or boxed futures): the simplest
  code, but one allocation per message (about 50-100 instructions for a jemalloc alloc and
  free). `tokio_util::sync::ReusableBoxFuture` would reuse the box, but the future borrows the
  message per call, so it would need owned messages. Rejected for the built-ins; it is what
  the async adapter does for applications.

## Risks and open questions

- **Cancellation today.** Check whether the current Noise and TLS senders can leave a partial
  frame when a `send` is cancelled mid-write (vkv-mm and vkv-raft use timeouts and
  `select!`). If so, that is a bug of 0.2 worth a fix of its own, independent of this design.
- **TLS without tokio-rustls.** Driving `rustls::Connection` by hand needs care at the edges:
  `wants_write` after `process_new_packets` (alerts, KeyUpdate replies written by the sending
  half), close_notify, partial records. `tests/tls.rs` covers most; keeping tokio-rustls for
  the handshake (`into_inner()`) lowers the risk.
- **kTLS key updates.** The KeyUpdate key schedule outside rustls, and kernel support for
  rekeying kTLS (version to be checked), are the hard part. Without them, kTLS sessions
  rekey only by session age.
- **kTLS receive edge cases:** records rustls buffered before the switch, control records
  mid-stream, `EBADMSG` on a bad record (close the session, count as a TLS failure).
- **Testing kTLS** needs a kernel with the `tls` module; tests skip when it is missing, and a
  test forces the fallback path.
- **Concurrent sends** serialize on a mutex per session, as today. Alternative B would change
  that.
- **API churn.** Third change of the setup API within 0.2.0; acceptable only because 0.2.0 is
  not released. `CHANGELOG.md` needs the renames (`Endpoint` → `NoiseEndpoint`,
  `SessionTransport` → `Transport`, `MsgSender`/`MsgReceiver` → `SendHalf`/`RecvHalf`).

## Plan

0. Check the cancellation behaviour of today's senders; fix it in 0.2 if needed.
1. `SendHalf`, `RecvHalf`, `Sender`, `Receiver`, `Security`, `Halves` and `Endpoint<S>`; Noise
   behind them with the `Framed` helper (no change to the wire format; the Noise tests and a
   byte capture against 0.2 prove it). A test cancels sends mid-flush and checks the stream
   stays intact.
2. `Transport` trait; vkv-raft, vkv-mm and `Node` on `Arc<dyn Transport>`; application
   sessions on the halves or the async adapter (custom-transport tests, vkv-bench `Plain`).
3. TLS behind `Security`: halves on `rustls::Connection` with the shared `Framed` helper.
4. Measure against 0.2.0: instruction counts per write (vkv-mm 64 B and 16 KB, vkv-raft3 over
   tcp and tls), allocations per message (counting allocator); then the full suite.
5. kTLS (feature `ktls`, Linux): setup with fallback, halves, control records; KeyUpdate
   last. Measure with timed runs against userspace TLS before deciding on a default.

Each step builds and passes `./check.sh --test`; one commit per step.

## As built

- `SecureEndpoint<S>` with the aliases `NoiseEndpoint` (also `Endpoint`) and `TlsEndpoint`.
  `Security` is crate-internal: applications bring a whole `Transport`, not a security
  layer. Its handshake gets the network and a context (config, stats); the gate (limits,
  accept loop) is part of the endpoint.
- `Security::connect`/`accept` return the `Session`, built from the halves; there is no
  `Halves` type.
- No shared `Framed` helper and no async adapter: Noise and TLS frame differently, and the
  poll-based halves of an application's transport are short (see `tests/custom.rs` and
  vkv-bench's `Plain`).
- Noise: `start_send` seals all frames of a message into one write buffer; the receiving
  half reads into a `BytesMut` and decrypts frame by frame.
- TLS: tokio-rustls runs the handshake only, then `into_inner()`. The halves share the
  `rustls::Connection` in a `parking_lot` mutex. Unlike the plan, the lock also covers the
  non-blocking socket calls of `read_tls`/`write_tls`, through a small sync adapter: it
  saves a copy of every record into a buffer of our own. rustls' buffer limit is off, a
  message goes in whole (bounded by `max_message`); small messages are coalesced with their
  header into one record, large ones are a header record and the body.
- Tests: a send cancelled mid-write three times, then receives cancelled again and again,
  for Noise (`tests/mem.rs`) and TLS (`tests/tls.rs`), with rekeying in between.
- kTLS (`ktls.rs`):
  - No `ktls` crate and no key schedule of our own: rustls 0.23.49 offers
    `dangerous_into_kernel_connection` on its *unbuffered* connections, whose
    `KernelConnection` computes the keys of `KeyUpdate`s (`update_tx_secret`,
    `update_rx_secret`). So the kTLS handshake runs on `UnbufferedClientConnection` /
    `UnbufferedServerConnection`, driven by vkv-net, reading exactly one record at a time: no
    byte past the handshake reaches rustls, nothing needs draining.
  - The tls ULP goes onto the socket before the handshake; if that fails, the session takes
    the userspace path (tokio-rustls) as before. Whether the kernel can (module, a second
    `TLS_TX` as key update) is probed once per process on a loopback socket.
  - Own uapi constants and `repr(C)` structs; libc for the syscalls only. Records of other
    types through `sendmsg`/`recvmsg` with a `repr(C)` control message instead of the CMSG
    macros.
  - Sending: a message goes straight into the socket with `writev` when nothing waits (no
    copy); the rest is buffered for `poll_flush`. A `KeyUpdate` (`update_not_requested`) is
    sent between messages, by the config's policy, before the cipher's confidentiality limit
    (records counted roughly), or when the peer asked for one.
  - Receiving: `recvmsg` into the buffer's spare capacity; alerts (`close_notify` ends the
    session), `KeyUpdate`s (new `TLS_RX` key) and tickets (ignored) come with their type.
  - Status: `ktls_sessions` in `TransportStatus`, the node status and the metrics.
  - A failed handshake sends rustls' alert with `process` on the same receive buffer: rustls
    keeps ranges into it, and an empty one panicked (found only with the module loaded).
- Measured (2026-12-16, vkv-bench full runs, benchmark mode, median of 3):
  - The redesign against the first design of the same commits and against v0.1.1: within
    ±3% per backend (geometric mean over all rows); single `vkv-mm` rows with 16 or 64 tasks
    swing ±30% both ways, as before.
  - Transports (`VKV_TRANSPORT`, the `tls` module loaded, kernel sessions and key updates
    confirmed in `/proc/net/tls_stat`): small values show no difference. With 16 KB values
    on `vkv-raft3` (64 tasks, put): Noise 9.4k/s, userspace TLS 12.7k/s, kTLS 13.9k/s, plain
    22.2k/s; overwrite 16 KB alike. kTLS gains 4-10% over userspace TLS there; Noise is about
    30% behind TLS with large messages (worth a look: frame size, copies). `vkv-mm` shows no
    transport difference (replication is off the operation path).
- Why Noise was slower: snow's default cipher, RustCrypto's `chacha20poly1305` (`chacha20`
  0.9, `poly1305` 0.8). Its AVX2 code is slower than aws-lc's assembly, and without
  `-C target-feature=+avx2` its intrinsics are not even inlined: per message, encrypted and
  decrypted, 9.7k cycles at 64 B and 88k at 16 KB, against 1.3k and 52k for aws-lc's
  ChaCha20-Poly1305 and 0.7k and 21k for the AES-256-GCM that TLS negotiates. The feature
  `noise-aws` gives Noise's frames aws-lc-rs' ChaCha20-Poly1305 (the same wire format;
  X25519, BLAKE2s and the random numbers stay snow's). In `vkv-raft3` the cipher's share of
  the cycles drops from 21% to 9% (put 64 B) and from 38% to 22% (put 16 KB). AES-GCM for
  Noise would gain more but change the pattern name, so old and new peers could not talk.
- Noise's transport phase is vkv-net's own (`noise_cipher.rs`), on the keys of snow's raw
  split (`risky-raw-split`): ChaChaPoly with Noise's nonce and `REKEY`, from aws-lc-rs with
  `noise-aws`, else from the `chacha20poly1305` crate. Receiving decrypts from the read buffer
  straight into the message's buffer; frames after the first are decrypted over the message's
  last two bytes, which are put back after reading kind and channel. The halves own their
  keys, without a lock. memmove's share in `vkv-raft3` (put 16 KB) drops from 14.4% to 12.4%
  without `noise-aws` and from 14.5% to 13.1% with it.
- Sending without a copy: a message comes in a `MsgBuf` with 8 bytes of room in front and 16
  behind, and `start_send_buf` takes it (a copy by default, so TLS, kTLS and the
  application's transports are unchanged). Noise encrypts it in place, the fragments back to
  front: a frame's kind and channel go over the last two plaintext bytes of the fragment
  before, which are put back after encrypting, and the two ciphertext bytes from there go into
  a 20-byte side piece with the previous tag and the frame's length. The first header is in
  the head room, the last tag in the tail room; `writev` sends the pieces. The wire format
  is unchanged. The other options were kind and channel as associated data in the clear (any
  fragment encrypts on its own, but a new wire format) and copying above 64 KB only. aws-lc-rs'
  `extra_in`, which would take header and body apart, runs generic C (the cipher's share went
  from 21% to 50%). With vkv-raft's requests and replies in `MsgBuf`, memmove's share at
  16 KB drops from 13.3% to 10.5% without `noise-aws` and from 14.4% to 11.7% with it.
- Encoding into the buffers: vkv-core's `Enc` writes into any `BufMut`. Multi-master encodes
  a message straight into a `MsgBuf`. Raft stays on postcard, which takes a byte string only
  whole: a `Cmd` is encoded into a buffer kept per thread, which grows only past the largest
  encoding so far, and copied by postcard into the message. The allocator's share in
  `vkv-raft3` drops by 1 to 3.6 points, memmove's by up to 1.2 at 16 KB.
- Sizing the buffers: `codec::bound` gives coarse upper bounds, an item's byte strings with
  their length prefixes plus 128 bytes for its other fields and 80 per counter part. A bound
  walks the items, not their fields; too small would only cost a reallocation, and tests check
  it against the exact size. The first version counted each encoding exactly with `Len`, six
  passes per Raft entry on a 3-node leader, 0.3 to 0.4% of the cycles, about as much as
  encoding; the bounds take about 0.1%. `mem::size_of` as the allowance was considered: it
  never covers the byte strings behind the handles, is no upper bound (a `u64` takes up to 10
  bytes as a varint, a `Stamp` 24 in memory and up to 40 encoded), and follows the memory
  layout (a boxed field shrinks it, the encoding stays). Not taken: writing the Append request by hand
  (the same bytes, one copy less per follower and none on receiving, but openraft's layout
  repeated in our code) and a structural serde form of `Cmd` (postcard writes the values
  straight, but a new wire format, and a new on-disk format for the WAL).
- Open: about 11% memmove even at 64 B, mostly openraft and tokio moving large futures; the
  copy from the scratch buffer into the message and `to_vec` when receiving stay.
- Open: the node status with one transport per Raft and multi-master.
