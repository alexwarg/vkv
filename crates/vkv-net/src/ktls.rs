//! Kernel TLS (feature `ktls`, Linux): after the rustls handshake, the record layer of a TCP
//! session moves into the kernel. The kernel encrypts what is written to the socket and
//! decrypts what is read from it; rustls keeps the key schedule ([`KernelConnection`]) for
//! `KeyUpdate`s.
//!
//! - The handshake runs on rustls' unbuffered connection and reads one record at a time: when
//!   it ends, no bytes of the records after it were read, and the kernel gets them all.
//! - kTLS is used when the kernel has the `tls` module loaded (or the process may load it) and
//!   can update the keys of a TLS 1.3 session (Linux 6.14 and later), checked once per process
//!   on a loopback socket; with AES-GCM and ChaCha20-Poly1305. Otherwise, and for streams that
//!   are not TCP, the session stays in userspace.
//! - Records other than application data come with their type in a control message: alerts
//!   (`close_notify` ends the session) and `KeyUpdate`s (a new receive key; one the peer asked
//!   for is answered before the next message).
//! - The sending half rekeys by the config (time, messages) and before the confidentiality
//!   limit of the cipher suite, which the kernel does not track.

use crate::endpoint::Ctx;
use crate::error::{HandshakeFailure, NetError, Result};
use crate::session::{RecvHalf, SendHalf};
use crate::stream::Stream;
use crate::tls::tls_failure;
use bytes::{Buf, Bytes, BytesMut};
use parking_lot::Mutex;
use rustls::client::{ClientConnectionData, UnbufferedClientConnection};
use rustls::kernel::KernelConnection;
use rustls::pki_types::ServerName;
use rustls::server::{ServerConnectionData, UnbufferedServerConnection};
use rustls::unbuffered::{
    ConnectionState, EncodeError, EncodeTlsData, InsufficientSizeError, UnbufferedConnectionCommon,
    UnbufferedStatus,
};
use rustls::{
    ClientConfig, CommonState, ConnectionTrafficSecrets, ExtractedSecrets, ServerConfig,
    SupportedCipherSuite,
};
use std::io;
use std::mem::{MaybeUninit, size_of};
use std::ops::Deref;
use std::os::fd::{AsRawFd, RawFd};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, ready};
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt, Interest};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tracing::{debug, info};

// the kernel's ABI (linux/tls.h, linux/tcp.h)
const TCP_ULP: libc::c_int = 31;
const SOL_TLS: libc::c_int = 282;
const TLS_TX: libc::c_int = 1;
const TLS_RX: libc::c_int = 2;
const TLS_SET_RECORD_TYPE: libc::c_int = 1;
const TLS_GET_RECORD_TYPE: libc::c_int = 2;
const TLS_1_3_VERSION: u16 = 0x0304;
const TLS_CIPHER_AES_GCM_128: u16 = 51;
const TLS_CIPHER_AES_GCM_256: u16 = 52;
const TLS_CIPHER_CHACHA20_POLY1305: u16 = 54;

// TLS record and handshake types
const ALERT: u8 = 21;
const HANDSHAKE: u8 = 22;
const APPLICATION_DATA: u8 = 23;
const NEW_SESSION_TICKET: u8 = 4;
const KEY_UPDATE: u8 = 24;

/// The largest plaintext of a record.
const RECORD: usize = 16 * 1024;

#[repr(C)]
struct CryptoInfo {
    version: u16,
    cipher_type: u16,
}

#[repr(C)]
struct AesGcm128 {
    info: CryptoInfo,
    iv: [u8; 8],
    key: [u8; 16],
    salt: [u8; 4],
    rec_seq: [u8; 8],
}

#[repr(C)]
struct AesGcm256 {
    info: CryptoInfo,
    iv: [u8; 8],
    key: [u8; 32],
    salt: [u8; 4],
    rec_seq: [u8; 8],
}

#[repr(C)]
struct Chacha20Poly1305 {
    info: CryptoInfo,
    iv: [u8; 12],
    key: [u8; 32],
    rec_seq: [u8; 8],
}

fn setsockopt<T>(fd: RawFd, level: libc::c_int, name: libc::c_int, value: &T) -> io::Result<()> {
    let len = libc::socklen_t::try_from(size_of::<T>()).expect("small option");
    // SAFETY: `value` points to `len` readable bytes for the duration of the call.
    let r = unsafe { libc::setsockopt(fd, level, name, std::ptr::from_ref(value).cast(), len) };
    if r == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn set_ulp(fd: RawFd) -> io::Result<()> {
    let name = *b"tls";
    setsockopt(fd, libc::SOL_TCP, TCP_ULP, &name)
}

/// Copies `from` into `to` (same length).
fn fill(to: &mut [u8], from: &[u8]) -> io::Result<()> {
    if to.len() == from.len() {
        to.copy_from_slice(from);
        Ok(())
    } else {
        Err(io::Error::other("unexpected key length"))
    }
}

/// Installs the keys of one direction (`TLS_TX` or `TLS_RX`).
fn set_keys(
    fd: RawFd,
    dir: libc::c_int,
    seq: u64,
    secrets: &ConnectionTrafficSecrets,
) -> io::Result<()> {
    let rec_seq = seq.to_be_bytes();
    match secrets {
        ConnectionTrafficSecrets::Aes128Gcm { key, iv } => {
            let mut info = AesGcm128 {
                info: CryptoInfo {
                    version: TLS_1_3_VERSION,
                    cipher_type: TLS_CIPHER_AES_GCM_128,
                },
                iv: [0; 8],
                key: [0; 16],
                salt: [0; 4],
                rec_seq,
            };
            fill(&mut info.key, key.as_ref())?;
            fill(&mut info.salt, &iv.as_ref()[..4])?;
            fill(&mut info.iv, &iv.as_ref()[4..])?;
            let r = setsockopt(fd, SOL_TLS, dir, &info);
            info.key.fill(0);
            r
        }
        ConnectionTrafficSecrets::Aes256Gcm { key, iv } => {
            let mut info = AesGcm256 {
                info: CryptoInfo {
                    version: TLS_1_3_VERSION,
                    cipher_type: TLS_CIPHER_AES_GCM_256,
                },
                iv: [0; 8],
                key: [0; 32],
                salt: [0; 4],
                rec_seq,
            };
            fill(&mut info.key, key.as_ref())?;
            fill(&mut info.salt, &iv.as_ref()[..4])?;
            fill(&mut info.iv, &iv.as_ref()[4..])?;
            let r = setsockopt(fd, SOL_TLS, dir, &info);
            info.key.fill(0);
            r
        }
        ConnectionTrafficSecrets::Chacha20Poly1305 { key, iv } => {
            let mut info = Chacha20Poly1305 {
                info: CryptoInfo {
                    version: TLS_1_3_VERSION,
                    cipher_type: TLS_CIPHER_CHACHA20_POLY1305,
                },
                iv: [0; 12],
                key: [0; 32],
                rec_seq,
            };
            fill(&mut info.key, key.as_ref())?;
            fill(&mut info.iv, iv.as_ref())?;
            let r = setsockopt(fd, SOL_TLS, dir, &info);
            info.key.fill(0);
            r
        }
        _ => Err(io::Error::other("cipher not supported by kTLS")),
    }
}

/// Whether this kernel can run kTLS sessions with key updates, checked once on a loopback
/// socket: the `tls` module, and a second `TLS_TX` (a key update) on a TLS 1.3 socket.
pub(crate) fn available() -> bool {
    static AVAILABLE: OnceLock<bool> = OnceLock::new();
    *AVAILABLE.get_or_init(|| match probe() {
        Ok(()) => {
            info!("kTLS available: TLS sessions over TCP use the kernel's record layer");
            true
        }
        Err(e) => {
            info!(error = %e, "kTLS not available: TLS sessions stay in userspace");
            false
        }
    })
}

fn probe() -> io::Result<()> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let client = std::net::TcpStream::connect(listener.local_addr()?)?;
    let _server = listener.accept()?;
    let fd = client.as_raw_fd();
    set_ulp(fd).map_err(|e| io::Error::new(e.kind(), format!("tcp ulp tls: {e}")))?;
    let info = AesGcm128 {
        info: CryptoInfo {
            version: TLS_1_3_VERSION,
            cipher_type: TLS_CIPHER_AES_GCM_128,
        },
        iv: [0; 8],
        key: [0; 16],
        salt: [0; 4],
        rec_seq: [0; 8],
    };
    setsockopt(fd, SOL_TLS, TLS_TX, &info)?;
    setsockopt(fd, SOL_TLS, TLS_TX, &info)
        .map_err(|e| io::Error::new(e.kind(), format!("no key updates: {e}")))
}

// --- the handshake --------------------------------------------------------------------------

/// The TCP stream of `stream` with the tls ULP attached, when kTLS is on and the kernel can
/// run it; else `stream` back, unchanged.
pub(crate) fn prepare(stream: Stream, enabled: bool) -> std::result::Result<TcpStream, Stream> {
    match stream {
        Stream::Tcp(tcp) if enabled && available() => match set_ulp(tcp.as_raw_fd()) {
            Ok(()) => Ok(tcp),
            Err(e) => {
                debug!(error = %e, "kTLS: no tls ulp, the session stays in userspace");
                Err(Stream::Tcp(tcp))
            }
        },
        stream => Err(stream),
    }
}

/// An unbuffered rustls connection, client or server.
trait Unbuffered: Deref<Target = UnbufferedConnectionCommon<Self::Data>> {
    type Data;

    fn process<'c, 'i>(
        &'c mut self,
        incoming: &'i mut [u8],
    ) -> UnbufferedStatus<'c, 'i, Self::Data>;

    fn into_kernel(self) -> std::result::Result<(ExtractedSecrets, Kernel), rustls::Error>;
}

impl Unbuffered for UnbufferedClientConnection {
    type Data = ClientConnectionData;

    fn process<'c, 'i>(
        &'c mut self,
        incoming: &'i mut [u8],
    ) -> UnbufferedStatus<'c, 'i, ClientConnectionData> {
        self.process_tls_records(incoming)
    }

    fn into_kernel(self) -> std::result::Result<(ExtractedSecrets, Kernel), rustls::Error> {
        let (secrets, kernel) = self.dangerous_into_kernel_connection()?;
        Ok((secrets, Kernel::Client(kernel)))
    }
}

impl Unbuffered for UnbufferedServerConnection {
    type Data = ServerConnectionData;

    fn process<'c, 'i>(
        &'c mut self,
        incoming: &'i mut [u8],
    ) -> UnbufferedStatus<'c, 'i, ServerConnectionData> {
        self.process_tls_records(incoming)
    }

    fn into_kernel(self) -> std::result::Result<(ExtractedSecrets, Kernel), rustls::Error> {
        let (secrets, kernel) = self.dangerous_into_kernel_connection()?;
        Ok((secrets, Kernel::Server(kernel)))
    }
}

/// A TLS record's header and body is at most this long (TLS 1.3: 2^14 + 256 of ciphertext).
const MAX_RECORD: usize = 5 + RECORD + 256;

/// Reads exactly one record onto `incoming`: nothing past the handshake reaches rustls.
async fn read_record(tcp: &mut TcpStream, incoming: &mut Vec<u8>) -> Result<()> {
    let start = incoming.len();
    incoming.resize(start + 5, 0);
    tcp.read_exact(&mut incoming[start..]).await?;
    let len = usize::from(u16::from_be_bytes([
        incoming[start + 3],
        incoming[start + 4],
    ]));
    if 5 + len > MAX_RECORD {
        return Err(NetError::Handshake(HandshakeFailure::Malformed));
    }
    incoming.resize(start + 5 + len, 0);
    tcp.read_exact(&mut incoming[start + 5..]).await?;
    Ok(())
}

/// Encodes a handshake record onto `outgoing`.
fn encode<D>(state: &mut EncodeTlsData<'_, D>, outgoing: &mut Vec<u8>) -> Result<()> {
    let start = outgoing.len();
    outgoing.resize(start + 4096, 0);
    let n = match state.encode(&mut outgoing[start..]) {
        Ok(n) => n,
        Err(EncodeError::InsufficientSize(InsufficientSizeError { required_size })) => {
            outgoing.resize(start + required_size, 0);
            state
                .encode(&mut outgoing[start..])
                .map_err(|_| NetError::Protocol("tls: encode"))?
        }
        Err(_) => return Err(NetError::Protocol("tls: encode")),
    };
    outgoing.truncate(start + n);
    Ok(())
}

/// Runs the handshake of `conn` on `tcp` to its end.
async fn handshake<C: Unbuffered>(conn: &mut C, tcp: &mut TcpStream) -> Result<()> {
    let mut incoming = Vec::new();
    let mut outgoing = Vec::new();
    loop {
        let UnbufferedStatus { discard, state } = conn.process(&mut incoming);
        let mut read = false;
        match state {
            Ok(ConnectionState::EncodeTlsData(mut state)) => encode(&mut state, &mut outgoing)?,
            Ok(ConnectionState::TransmitTlsData(state)) => {
                tcp.write_all(&outgoing).await?;
                outgoing.clear();
                state.done();
            }
            // a server may send (WriteTraffic) after its flight, before the client finished
            Ok(ConnectionState::BlockedHandshake | ConnectionState::WriteTraffic(_)) => read = true,
            Ok(ConnectionState::PeerClosed | ConnectionState::Closed) => {
                return Err(NetError::Handshake(HandshakeFailure::Io));
            }
            Ok(_) => return Err(NetError::Protocol("tls: data during the handshake")),
            Err(e) => {
                send_alert(conn, &mut incoming, tcp).await;
                return Err(NetError::Handshake(tls_failure(&e)));
            }
        }
        incoming.drain(..discard);
        if !conn.is_handshaking() && outgoing.is_empty() {
            return if incoming.is_empty() {
                Ok(())
            } else {
                Err(NetError::Protocol("tls: records after the handshake"))
            };
        }
        if read {
            read_record(tcp, &mut incoming).await?;
        }
    }
}

/// Sends the alert rustls queued after a failed handshake, if it did; best effort. `incoming`
/// is the buffer of the failed `process`: rustls may still hold ranges into it.
async fn send_alert<C: Unbuffered>(conn: &mut C, incoming: &mut [u8], tcp: &mut TcpStream) {
    let mut outgoing = Vec::new();
    for _ in 0..4 {
        match conn.process(incoming).state {
            Ok(ConnectionState::EncodeTlsData(mut state)) => {
                if encode(&mut state, &mut outgoing).is_err() {
                    return;
                }
            }
            Ok(ConnectionState::TransmitTlsData(state)) => {
                state.done();
                tcp.write_all(&outgoing).await.ok();
                return;
            }
            _ => break,
        }
    }
    if !outgoing.is_empty() {
        tcp.write_all(&outgoing).await.ok();
    }
}

/// A kTLS session to a server: `check` sees the peer before the keys go into the kernel.
pub(crate) async fn client(
    mut tcp: TcpStream,
    config: Arc<ClientConfig>,
    name: ServerName<'static>,
    ctx: &Ctx,
    check: impl FnOnce(&CommonState) -> std::result::Result<(), HandshakeFailure>,
) -> Result<(KtlsTx, KtlsRx)> {
    let mut conn = UnbufferedClientConnection::new(config, name)
        .map_err(|e| NetError::Handshake(tls_failure(&e)))?;
    handshake(&mut conn, &mut tcp).await?;
    check(&conn).map_err(NetError::Handshake)?;
    let (secrets, kernel) = conn.into_kernel().map_err(|e| tls_err(&e))?;
    halves(tcp, &secrets, kernel, ctx)
}

/// A kTLS session from a client; `check` names the peer.
pub(crate) async fn server<T>(
    mut tcp: TcpStream,
    config: Arc<ServerConfig>,
    ctx: &Ctx,
    check: impl FnOnce(&CommonState) -> std::result::Result<T, HandshakeFailure>,
) -> std::result::Result<(T, KtlsTx, KtlsRx), HandshakeFailure> {
    let failure = |e: NetError| match e {
        NetError::Handshake(f) => f,
        NetError::Io(_) | NetError::Closed => HandshakeFailure::Io,
        _ => HandshakeFailure::Tls,
    };
    let mut conn = UnbufferedServerConnection::new(config).map_err(|e| tls_failure(&e))?;
    handshake(&mut conn, &mut tcp).await.map_err(failure)?;
    let peer = check(&conn)?;
    let (secrets, kernel) = conn.into_kernel().map_err(|e| tls_failure(&e))?;
    let (tx, rx) = halves(tcp, &secrets, kernel, ctx).map_err(failure)?;
    Ok((peer, tx, rx))
}

// --- setup ----------------------------------------------------------------------------------

enum Kernel {
    Client(KernelConnection<ClientConnectionData>),
    Server(KernelConnection<ServerConnectionData>),
}

impl Kernel {
    fn update_tx(&mut self) -> std::result::Result<(u64, ConnectionTrafficSecrets), rustls::Error> {
        match self {
            Kernel::Client(k) => k.update_tx_secret(),
            Kernel::Server(k) => k.update_tx_secret(),
        }
    }

    fn update_rx(&mut self) -> std::result::Result<(u64, ConnectionTrafficSecrets), rustls::Error> {
        match self {
            Kernel::Client(k) => k.update_rx_secret(),
            Kernel::Server(k) => k.update_rx_secret(),
        }
    }

    fn suite(&self) -> SupportedCipherSuite {
        match self {
            Kernel::Client(k) => k.negotiated_cipher_suite(),
            Kernel::Server(k) => k.negotiated_cipher_suite(),
        }
    }
}

/// What the halves share: the key schedule, and whether the peer asked for a key update.
struct Shared {
    kernel: Mutex<Kernel>,
    update_requested: AtomicBool,
}

fn tls_err(e: &rustls::Error) -> NetError {
    debug!(error = %e, "kTLS");
    NetError::Protocol("ktls")
}

/// Installs the keys in the kernel and makes the halves.
fn halves(
    tcp: TcpStream,
    secrets: &ExtractedSecrets,
    kernel: Kernel,
    ctx: &Ctx,
) -> Result<(KtlsTx, KtlsRx)> {
    let fd = tcp.as_raw_fd();
    let record_limit = match kernel.suite() {
        SupportedCipherSuite::Tls13(s) => s.common.confidentiality_limit,
        #[allow(
            unreachable_patterns,
            reason = "TLS 1.2 only with rustls' feature tls12"
        )]
        _ => return Err(NetError::Protocol("ktls: not TLS 1.3")),
    };
    set_keys(fd, TLS_TX, secrets.tx.0, &secrets.tx.1)?;
    set_keys(fd, TLS_RX, secrets.rx.0, &secrets.rx.1)?;
    ctx.stats.ktls_opened();

    let shared = Arc::new(Shared {
        kernel: Mutex::new(kernel),
        update_requested: AtomicBool::new(false),
    });
    let (r, w) = tcp.into_split();
    let created = Instant::now();
    let tx = KtlsTx {
        w,
        shared: shared.clone(),
        created,
        ctx: ctx.clone(),
        rekeyed_at: created,
        since_rekey: 0,
        records: 0,
        // well before the limit: messages are counted in records only roughly
        record_limit: record_limit / 2,
        out: BytesMut::new(),
        update: false,
        failed: false,
        closing: Closing::Open,
    };
    let rx = KtlsRx {
        r,
        shared,
        created,
        ctx: ctx.clone(),
        buf: BytesMut::new(),
    };
    Ok((tx, rx))
}

// --- records with a type ---------------------------------------------------------------------

/// The control message of a record type: a header and one byte (`CMSG_SPACE(1)` bytes).
#[repr(C)]
struct RecordType {
    header: libc::cmsghdr,
    typ: [u8; 8],
}

impl RecordType {
    fn new() -> Self {
        // SAFETY: all-zero is a valid `cmsghdr` (integers only).
        let header = unsafe { std::mem::zeroed() };
        Self {
            header,
            typ: [0; 8],
        }
    }
}

/// A `msghdr` with one iovec and the control buffer `control`.
fn msghdr(iov: &mut libc::iovec, control: &mut RecordType) -> libc::msghdr {
    // SAFETY: all-zero is a valid `msghdr` (null pointers, zero lengths).
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = std::ptr::from_mut(iov);
    msg.msg_iovlen = 1;
    msg.msg_control = std::ptr::from_mut(control).cast();
    msg.msg_controllen = size_of::<RecordType>() as _;
    msg
}

/// Sends one record of `typ` (not application data) with `body`.
fn send_record(fd: RawFd, typ: u8, body: &[u8]) -> io::Result<usize> {
    let mut control = RecordType::new();
    control.header.cmsg_level = SOL_TLS;
    control.header.cmsg_type = TLS_SET_RECORD_TYPE;
    control.header.cmsg_len = (size_of::<libc::cmsghdr>() + 1) as _;
    control.typ[0] = typ;
    let mut iov = libc::iovec {
        iov_base: body.as_ptr().cast_mut().cast(),
        iov_len: body.len(),
    };
    let msg = msghdr(&mut iov, &mut control);
    // SAFETY: `msg` points to `iov` (the readable `body`) and `control`, both alive here.
    let n = unsafe { libc::sendmsg(fd, &raw const msg, libc::MSG_DONTWAIT) };
    usize::try_from(n).map_err(|_| io::Error::last_os_error())
}

/// What one `recvmsg` returned.
enum Received {
    /// `n` bytes of application data appended to the buffer; 0 at the end of the stream.
    Data(usize),
    /// A record of another type; its body is in the array (at most 64 bytes are kept).
    Control(u8, [u8; 64], usize),
}

/// Receives application data into the spare capacity of `buf`, or one record of another type.
fn recv_record(fd: RawFd, buf: &mut BytesMut) -> io::Result<Received> {
    let mut control = RecordType::new();
    let spare: &mut [MaybeUninit<u8>] = buf.spare_capacity_mut();
    let mut iov = libc::iovec {
        iov_base: spare.as_mut_ptr().cast(),
        iov_len: spare.len(),
    };
    let mut msg = msghdr(&mut iov, &mut control);
    // SAFETY: `msg` points to `iov` (the writable spare capacity) and `control`, both alive.
    let n = unsafe { libc::recvmsg(fd, &raw mut msg, libc::MSG_DONTWAIT) };
    let n = usize::try_from(n).map_err(|_| io::Error::last_os_error())?;
    // the kernel's only control message here is the record type, if not application data
    let typ = if msg.msg_controllen > size_of::<libc::cmsghdr>()
        && control.header.cmsg_level == SOL_TLS
        && control.header.cmsg_type == TLS_GET_RECORD_TYPE
    {
        control.typ[0]
    } else {
        APPLICATION_DATA
    };
    let len = buf.len();
    // SAFETY: recvmsg initialized `n` bytes of the spare capacity.
    unsafe { buf.set_len(len + n) };
    if typ == APPLICATION_DATA {
        return Ok(Received::Data(n));
    }
    let mut body = [0u8; 64];
    let kept = n.min(body.len());
    body[..kept].copy_from_slice(&buf[len..len + kept]);
    buf.truncate(len);
    Ok(Received::Control(typ, body, n))
}

// --- the halves ------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Closing {
    Open,
    /// `close_notify` sent; the socket is shut down next.
    Notified,
}

/// The sending half of a kTLS session: plaintext into the socket, the kernel makes the records.
pub(crate) struct KtlsTx {
    w: OwnedWriteHalf,
    shared: Arc<Shared>,
    created: Instant,
    ctx: Ctx,
    rekeyed_at: Instant,
    since_rekey: u64,
    /// Records sent under the current key, roughly.
    records: u64,
    record_limit: u64,
    /// Plaintext the socket did not take yet.
    out: BytesMut,
    /// A `KeyUpdate` to send ahead of `out`.
    update: bool,
    failed: bool,
    closing: Closing,
}

impl KtlsTx {
    fn tcp(&self) -> &TcpStream {
        self.w.as_ref()
    }

    /// Sends a record of `typ` with `body`, waiting for the socket.
    fn poll_record(&self, cx: &mut Context<'_>, typ: u8, body: &[u8]) -> Poll<Result<()>> {
        let tcp = self.tcp();
        loop {
            ready!(tcp.poll_write_ready(cx))?;
            match tcp.try_io(Interest::WRITABLE, || {
                send_record(tcp.as_raw_fd(), typ, body)
            }) {
                Ok(n) if n == body.len() => return Poll::Ready(Ok(())),
                Ok(_) => return Poll::Ready(Err(NetError::Protocol("ktls: short record"))),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Poll::Ready(Err(e.into())),
            }
        }
    }

    fn poll_send(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        if self.update {
            // update_not_requested: the peer rekeys by its own policy
            ready!(self.poll_record(cx, HANDSHAKE, &[KEY_UPDATE, 0, 0, 1, 0]))?;
            let (seq, secrets) = self
                .shared
                .kernel
                .lock()
                .update_tx()
                .map_err(|e| tls_err(&e))?;
            set_keys(self.tcp().as_raw_fd(), TLS_TX, seq, &secrets)?;
            self.update = false;
        }
        while !self.out.is_empty() {
            match ready!(Pin::new(&mut self.w).poll_write(cx, &self.out))? {
                0 => return Poll::Ready(Err(io::Error::from(io::ErrorKind::WriteZero).into())),
                n => self.out.advance(n),
            }
        }
        Poll::Ready(Ok(()))
    }

    /// Writes as much of `header` and `msg` as the socket takes now, without waiting.
    fn write_now(&self, header: &[u8], msg: &[u8]) -> usize {
        let iovs = [
            libc::iovec {
                iov_base: header.as_ptr().cast_mut().cast(),
                iov_len: header.len(),
            },
            libc::iovec {
                iov_base: msg.as_ptr().cast_mut().cast(),
                iov_len: msg.len(),
            },
        ];
        let tcp = self.tcp();
        let written = tcp.try_io(Interest::WRITABLE, || {
            // SAFETY: the iovecs point to the readable slices of `parts`.
            let n = unsafe { libc::writev(tcp.as_raw_fd(), iovs.as_ptr(), 2) };
            usize::try_from(n).map_err(|_| io::Error::last_os_error())
        });
        written.unwrap_or(0)
    }
}

impl SendHalf for KtlsTx {
    fn start_send(&mut self, channel: u8, msg: &[u8]) -> Result<()> {
        if self.failed {
            return Err(NetError::Closed);
        }
        let config = &self.ctx.config;
        if self.created.elapsed() > config.reject_after {
            return Err(NetError::Expired);
        }
        if msg.len() > config.max_message {
            return Err(NetError::TooLarge);
        }
        let len = u32::try_from(msg.len()).map_err(|_| NetError::TooLarge)?;
        let mut header = [0u8; 5];
        header[0] = channel;
        header[1..].copy_from_slice(&len.to_be_bytes());

        // a key update goes out only between messages, ahead of this one
        if self.out.is_empty() && !self.update {
            let asked = self.shared.update_requested.swap(false, Ordering::AcqRel);
            let due = self.rekeyed_at.elapsed() >= config.rekey_after
                || self.since_rekey >= config.rekey_after_messages
                || self.records >= self.record_limit;
            if asked || due {
                self.update = true;
                self.rekeyed_at = Instant::now();
                self.since_rekey = 0;
                self.records = 0;
                self.ctx.stats.rekeyed();
            }
        }
        self.since_rekey += 1;
        self.records += u64::try_from((msg.len() + 5).div_ceil(RECORD)).unwrap_or(u64::MAX);

        // straight into the socket if nothing waits; the rest is kept for poll_flush
        let written = if self.out.is_empty() && !self.update {
            self.write_now(&header, msg)
        } else {
            0
        };
        if written < header.len() {
            self.out.extend_from_slice(&header[written..]);
            self.out.extend_from_slice(msg);
        } else {
            self.out.extend_from_slice(&msg[written - header.len()..]);
        }
        Ok(())
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let r = ready!(self.poll_send(cx));
        self.failed |= r.is_err();
        Poll::Ready(r)
    }

    fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        ready!(self.poll_flush(cx))?;
        if self.closing == Closing::Open {
            // close_notify: warning level, description 0
            ready!(self.poll_record(cx, ALERT, &[1, 0]))?;
            self.closing = Closing::Notified;
        }
        Pin::new(&mut self.w).poll_shutdown(cx).map_err(Into::into)
    }
}

/// The receiving half of a kTLS session: plaintext from the socket, and the records of other
/// types.
pub(crate) struct KtlsRx {
    r: OwnedReadHalf,
    shared: Arc<Shared>,
    created: Instant,
    ctx: Ctx,
    buf: BytesMut,
}

impl KtlsRx {
    /// Handles a record that is not application data. `Ok(false)` ends the session cleanly.
    fn control(&self, typ: u8, body: &[u8], len: usize) -> Result<bool> {
        match typ {
            ALERT if len == 2 && body[1] == 0 => Ok(false),
            ALERT => Err(NetError::Protocol("tls alert")),
            HANDSHAKE if len <= body.len() => {
                let mut rest = &body[..len];
                while rest.len() >= 4 {
                    let n = usize::from(u16::from_be_bytes([rest[2], rest[3]]))
                        + (usize::from(rest[1]) << 16);
                    let (kind, msg) = (
                        rest[0],
                        rest.get(4..4 + n)
                            .ok_or(NetError::Protocol("tls: short handshake message"))?,
                    );
                    match kind {
                        KEY_UPDATE if msg.len() == 1 => {
                            let (seq, secrets) = self
                                .shared
                                .kernel
                                .lock()
                                .update_rx()
                                .map_err(|e| tls_err(&e))?;
                            set_keys(self.r.as_ref().as_raw_fd(), TLS_RX, seq, &secrets)?;
                            if msg[0] == 1 {
                                self.shared.update_requested.store(true, Ordering::Release);
                            }
                        }
                        // no resumption: tickets are not kept (and not sent by vkv's servers)
                        NEW_SESSION_TICKET => {}
                        _ => return Err(NetError::Protocol("tls: unexpected handshake message")),
                    }
                    rest = &rest[4 + n..];
                }
                if rest.is_empty() {
                    Ok(true)
                } else {
                    Err(NetError::Protocol("tls: short handshake message"))
                }
            }
            HANDSHAKE => Err(NetError::Protocol("tls: handshake record too large")),
            _ => Err(NetError::Protocol("tls: unexpected record")),
        }
    }

    /// Reads more plaintext into `buf`.
    fn poll_fill(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        if self.buf.capacity() - self.buf.len() < RECORD {
            self.buf.reserve(4 * RECORD);
        }
        loop {
            let tcp = self.r.as_ref();
            ready!(tcp.poll_read_ready(cx))?;
            let fd = tcp.as_raw_fd();
            let buf = &mut self.buf;
            match tcp.try_io(Interest::READABLE, || recv_record(fd, buf)) {
                Ok(Received::Data(0)) => return Poll::Ready(Err(NetError::Closed)),
                Ok(Received::Data(_)) => return Poll::Ready(Ok(())),
                Ok(Received::Control(typ, body, len)) => {
                    if !self.control(typ, &body, len)? {
                        return Poll::Ready(Err(NetError::Closed));
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) if e.raw_os_error() == Some(libc::EBADMSG) => {
                    return Poll::Ready(Err(NetError::Decrypt));
                }
                Err(e) => return Poll::Ready(Err(e.into())),
            }
        }
    }
}

impl RecvHalf for KtlsRx {
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Result<(u8, Bytes)>> {
        loop {
            if self.created.elapsed() > self.ctx.config.reject_after {
                return Poll::Ready(Err(NetError::Expired));
            }
            if self.buf.len() >= 5 {
                let len = u32::from_be_bytes(self.buf[1..5].try_into().expect("4 bytes")) as usize;
                if len > self.ctx.config.max_message {
                    return Poll::Ready(Err(NetError::TooLarge));
                }
                if self.buf.len() >= 5 + len {
                    let mut msg = self.buf.split_to(5 + len);
                    let channel = msg[0];
                    msg.advance(5);
                    return Poll::Ready(Ok((channel, msg.freeze())));
                }
                self.buf.reserve(5 + len - self.buf.len());
            }
            ready!(self.poll_fill(cx))?;
        }
    }
}
