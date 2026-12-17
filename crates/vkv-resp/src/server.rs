//! The RESP2 server: connections, authentication, client registry, and the commands that are
//! about the connection or streams rather than the keyspace.

use crate::cmd::{self, Executed, Reply};
use crate::protocol::{Limits, ProtocolError, big_command_len, encode, parse};
use crate::streams::{IdSpec, StreamId, Streams, entry_reply};
use bytes::{Buf, Bytes, BytesMut};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tracing::{debug, warn};
use vkv_core::Keyspace;
use vkv_core::keyspace::parse_i64;

/// Reported as `valkey_version` / `redis_version`, the versions whose commands vkv implements.
const VALKEY_VERSION: &str = "9.2.0";
const REDIS_VERSION: &str = "7.2.4";

#[derive(Debug, Clone)]
pub struct RespConfig {
    /// `requirepass`: clients must `AUTH` first. `None` = no authentication.
    pub password: Option<String>,
    pub max_clients: usize,
    pub limits: Limits,
}

impl Default for RespConfig {
    fn default() -> Self {
        Self {
            password: None,
            max_clients: 10_000,
            limits: Limits::default(),
        }
    }
}

/// One connected client, as shown by `CLIENT LIST`.
#[derive(Debug)]
struct ClientInfo {
    id: u64,
    addr: SocketAddr,
    laddr: SocketAddr,
    created: Instant,
    name: Mutex<String>,
    lib: Mutex<(String, String)>,
    /// Last (or current, while blocked) command, as `cmd=` shows it.
    cmd: Mutex<String>,
    last_active: Mutex<Instant>,
    commands: AtomicU64,
    kill: Notify,
}

impl ClientInfo {
    fn line(&self) -> String {
        let now = Instant::now();
        let lib = self.lib.lock();
        format!(
            "id={} addr={} laddr={} fd=0 name={} age={} idle={} flags=N capa= db=0 sub=0 psub=0 \
             ssub=0 multi=-1 watch=0 qbuf=0 qbuf-free=0 argv-mem=0 multi-mem=0 rbs=0 rbp=0 obl=0 \
             oll=0 omem=0 tot-mem=0 events=r cmd={} user=default redir=-1 resp=2 lib-name={} \
             lib-ver={} tot-cmds={}",
            self.id,
            self.addr,
            self.laddr,
            self.name.lock(),
            now.duration_since(self.created).as_secs(),
            now.duration_since(*self.last_active.lock()).as_secs(),
            self.cmd.lock(),
            lib.0,
            lib.1,
            self.commands.load(Ordering::Relaxed),
        )
    }
}

/// Serves RESP2 over TCP against a shared [`Keyspace`].
/// Receives the effects of writes made over RESP, e.g. to replicate them.
pub type EffectSink = Arc<dyn Fn(vkv_core::Effects) + Send + Sync>;

pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Executes write commands instead of the local keyspace, e.g. through Raft (`vkv::Node`).
/// Reads stay local: see [`RespServer::with_backend`].
pub trait Backend: Send + Sync + 'static {
    fn write(&self, op: vkv_core::Op) -> BoxFuture<'_, vkv_core::OpResult>;
}

const INVALID_CLIENT_NAME: &str =
    "ERR Client names cannot contain spaces, newlines or special characters.";

/// A client name or library name/version as Valkey allows it: printable ASCII, no spaces. Its
/// field in `CLIENT LIST` then cannot be mistaken for other fields or lines.
fn valid_name(b: &[u8]) -> bool {
    b.iter().all(|b| (b'!'..=b'~').contains(b))
}

/// `b` for a field of `CLIENT LIST`: what [`valid_name`] would reject shown as `?`.
fn shown(b: &[u8]) -> String {
    b.iter()
        .map(|b| {
            if (b'!'..=b'~').contains(b) {
                *b as char
            } else {
                '?'
            }
        })
        .collect()
}

/// Room after a large argument for the (small) arguments that may follow it in its command.
const BIG_COMMAND_SLACK: usize = 1024;

pub struct RespServer {
    ks: Arc<Keyspace>,
    /// Node-local keys, read from here when it has them (with a backend).
    local: Option<Arc<Keyspace>>,
    sink: Option<EffectSink>,
    backend: Option<Arc<dyn Backend>>,
    streams: Streams,
    config: RespConfig,
    clients: Mutex<BTreeMap<u64, Arc<ClientInfo>>>,
    next_id: AtomicU64,
    connected: AtomicUsize,
    total_connections: AtomicU64,
    total_commands: AtomicU64,
    started: Instant,
}

impl std::fmt::Debug for RespServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RespServer")
            .field("connected", &self.connected)
            .finish_non_exhaustive()
    }
}

/// What a command asks the connection to do after replying.
enum After {
    Continue,
    Close,
}

struct Conn {
    info: Arc<ClientInfo>,
    authenticated: bool,
}

impl RespServer {
    pub fn new(ks: Arc<Keyspace>, config: RespConfig) -> Arc<Self> {
        Self::with_sink(ks, config, None)
    }

    /// Like [`RespServer::new`]; the effects of every write go to `sink`.
    pub fn with_sink(ks: Arc<Keyspace>, config: RespConfig, sink: Option<EffectSink>) -> Arc<Self> {
        Self::build(ks, config, sink, None)
    }

    /// Like [`RespServer::new`]; write commands go to `backend`. Reads look in `ks` and, for
    /// the keys it holds, in `local`: the keyspace of node-local keys the backend writes to.
    pub fn with_backend(
        ks: Arc<Keyspace>,
        local: Option<Arc<Keyspace>>,
        config: RespConfig,
        backend: Arc<dyn Backend>,
    ) -> Arc<Self> {
        let mut server = Self::build(ks, config, None, Some(backend));
        Arc::get_mut(&mut server).expect("just built").local = local;
        server
    }

    fn build(
        ks: Arc<Keyspace>,
        config: RespConfig,
        sink: Option<EffectSink>,
        backend: Option<Arc<dyn Backend>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            ks,
            local: None,
            sink,
            backend,
            streams: Streams::default(),
            config,
            clients: Mutex::new(BTreeMap::new()),
            next_id: AtomicU64::new(1),
            connected: AtomicUsize::new(0),
            total_connections: AtomicU64::new(0),
            total_commands: AtomicU64::new(0),
            started: Instant::now(),
        })
    }

    pub fn keyspace(&self) -> &Arc<Keyspace> {
        &self.ks
    }

    fn keyspaces(&self) -> cmd::Keyspaces<'_> {
        cmd::Keyspaces {
            main: &self.ks,
            local: self.local.as_deref(),
        }
    }

    /// Binds `addr` and serves until the task is dropped. Returns the bound address via `ready`.
    pub async fn bind(
        self: Arc<Self>,
        addr: SocketAddr,
    ) -> io::Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
        let listener = TcpListener::bind(addr).await?;
        let local = listener.local_addr()?;
        Ok((local, tokio::spawn(self.serve(listener))))
    }

    /// Accepts connections on `listener` forever.
    pub async fn serve(self: Arc<Self>, listener: TcpListener) {
        loop {
            match listener.accept().await {
                Ok((stream, addr)) => {
                    let this = self.clone();
                    tokio::spawn(async move {
                        if let Err(e) = this.handle(stream, addr).await {
                            debug!(%addr, error = %e, "RESP connection closed");
                        }
                    });
                }
                Err(e) => {
                    warn!(error = %e, "RESP accept failed");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    async fn handle(self: Arc<Self>, mut stream: TcpStream, addr: SocketAddr) -> io::Result<()> {
        stream.set_nodelay(true).ok();
        if self.connected.load(Ordering::Relaxed) >= self.config.max_clients {
            stream
                .write_all(b"-ERR max number of clients reached\r\n")
                .await?;
            return Ok(());
        }
        let laddr = stream.local_addr()?;
        let info = Arc::new(ClientInfo {
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            addr,
            laddr,
            created: Instant::now(),
            name: Mutex::new(String::new()),
            lib: Mutex::new(Default::default()),
            cmd: Mutex::new("NULL".into()),
            last_active: Mutex::new(Instant::now()),
            commands: AtomicU64::new(0),
            kill: Notify::new(),
        });
        self.clients.lock().insert(info.id, info.clone());
        self.connected.fetch_add(1, Ordering::Relaxed);
        self.total_connections.fetch_add(1, Ordering::Relaxed);
        let mut conn = Conn {
            info: info.clone(),
            authenticated: self.config.password.is_none(),
        };
        let result = tokio::select! {
            r = self.run(&mut stream, &mut conn) => r,
            () = info.kill.notified() => Ok(()),
        };
        self.clients.lock().remove(&info.id);
        self.connected.fetch_sub(1, Ordering::Relaxed);
        result
    }

    async fn run(&self, stream: &mut TcpStream, conn: &mut Conn) -> io::Result<()> {
        let mut buf = BytesMut::with_capacity(16 * 1024);
        let mut out = Vec::with_capacity(16 * 1024);
        loop {
            if stream.read_buf(&mut buf).await? == 0 {
                return Ok(());
            }
            loop {
                let limits = if conn.authenticated {
                    self.config.limits
                } else {
                    self.config.limits.unauthenticated()
                };
                if buf.len() > limits.max_query_buffer {
                    warn!(
                        addr = %conn.info.addr,
                        buffered = buf.len(),
                        "closing RESP client that reached the query buffer limit"
                    );
                    return Ok(());
                }
                // A command with a large argument gets a buffer of its own size, so a value
                // stored from it pins about its own size (see `cmd::stored`). One that arrived
                // complete in the shared read buffer is copied out of it.
                let mut own = None;
                if let Some(len) = big_command_len(&buf, &limits)
                    && buf.len() >= len
                    && buf.capacity() != len + BIG_COMMAND_SLACK
                {
                    let mut exact = BytesMut::with_capacity(len);
                    exact.extend_from_slice(&buf[..len]);
                    buf.advance(len);
                    own = Some(exact);
                }
                match parse(own.as_mut().unwrap_or(&mut buf), &limits) {
                    Ok(None) => {
                        // a large argument on its way: read it into a buffer of its command's
                        // size, so the value stored from it owns its allocation
                        if let Some(len) = big_command_len(&buf, &limits) {
                            let want = len + BIG_COMMAND_SLACK;
                            if buf.capacity() != want {
                                let mut exact = BytesMut::with_capacity(want);
                                exact.extend_from_slice(&buf);
                                buf = exact;
                            }
                        }
                        break;
                    }
                    Ok(Some(argv)) if argv.is_empty() => continue,
                    Ok(Some(argv)) => {
                        let (reply, after) = self.dispatch(conn, &argv).await;
                        encode(&reply, &mut out);
                        if let After::Close = after {
                            stream.write_all(&out).await?;
                            return Ok(());
                        }
                    }
                    Err(ProtocolError(msg)) => {
                        encode(&Reply::Error(msg), &mut out);
                        stream.write_all(&out).await?;
                        return Ok(());
                    }
                }
                // don't let a long pipeline grow the output buffer without bound
                if out.len() > 1024 * 1024 {
                    stream.write_all(&out).await?;
                    out.clear();
                }
            }
            if !out.is_empty() {
                stream.write_all(&out).await?;
                out.clear();
            }
        }
    }

    async fn dispatch(&self, conn: &mut Conn, argv: &[Bytes]) -> (Reply, After) {
        let name = String::from_utf8_lossy(&argv[0]).to_ascii_lowercase();
        let info = &conn.info;
        *info.last_active.lock() = Instant::now();
        info.commands.fetch_add(1, Ordering::Relaxed);
        self.total_commands.fetch_add(1, Ordering::Relaxed);
        // shown by `CLIENT LIST`, also for clients that have not authenticated: no spaces or
        // line breaks, which would let a client forge fields or lines there
        *info.cmd.lock() = match (name.as_str(), argv.get(1)) {
            ("client" | "command" | "config", Some(sub)) => {
                format!(
                    "{}|{}",
                    shown(name.as_bytes()),
                    shown(&sub.to_ascii_lowercase())
                )
            }
            _ => shown(name.as_bytes()),
        };

        if !conn.authenticated && !matches!(name.as_str(), "auth" | "hello" | "quit") {
            return (
                Reply::Error("NOAUTH Authentication required.".into()),
                After::Continue,
            );
        }
        match self.command(conn, &name, argv).await {
            Ok(r) => r,
            Err(e) => (Reply::Error(e), After::Continue),
        }
    }

    fn check_password(&self, user: Option<&[u8]>, pass: &[u8]) -> Result<(), String> {
        let Some(expected) = &self.config.password else {
            return Err(
                "ERR AUTH <password> called without any password configured for the \
                        default user. Are you sure your configuration is correct?"
                    .into(),
            );
        };
        let user_ok = user.is_none_or(|u| u == b"default");
        // constant-time compare
        let (a, b) = (expected.as_bytes(), pass);
        let same_len = a.len() == b.len();
        let diff = a
            .iter()
            .zip(b.iter().chain(std::iter::repeat(&0)))
            .fold(0u8, |acc, (x, y)| acc | (x ^ y));
        if user_ok && same_len && diff == 0 {
            Ok(())
        } else {
            Err("WRONGPASS invalid username-password pair or user is disabled.".into())
        }
    }

    async fn command(
        &self,
        conn: &mut Conn,
        name: &str,
        argv: &[Bytes],
    ) -> Result<(Reply, After), String> {
        let arity = |min: usize, max: usize| {
            if argv.len() < min || argv.len() > max {
                Err(vkv_core::Error::WrongArity(name.to_string()).to_string())
            } else {
                Ok(())
            }
        };
        let is = |i: usize, s: &str| {
            argv.get(i)
                .is_some_and(|a| a.eq_ignore_ascii_case(s.as_bytes()))
        };
        let ok = |r: Reply| Ok((r, After::Continue));
        match name {
            "auth" => {
                arity(2, 3)?;
                let (user, pass) = match argv.len() {
                    2 => (None, &argv[1]),
                    _ => (Some(&argv[1][..]), &argv[2]),
                };
                self.check_password(user, pass)?;
                conn.authenticated = true;
                ok(Reply::Ok)
            }
            "hello" => {
                if let Some(v) = argv.get(1) {
                    match parse_i64(v) {
                        Some(2) => {}
                        Some(_) => return Err("NOPROTO unsupported protocol version".into()),
                        None => {
                            return Err(
                                "ERR Protocol version is not an integer or out of range".into()
                            );
                        }
                    }
                }
                let mut i = 2;
                let mut setname = None;
                while i < argv.len() {
                    if is(i, "auth") && i + 2 < argv.len() {
                        self.check_password(Some(&argv[i + 1]), &argv[i + 2])?;
                        conn.authenticated = true;
                        i += 3;
                    } else if is(i, "setname") && i + 1 < argv.len() {
                        if !valid_name(&argv[i + 1]) {
                            return Err(INVALID_CLIENT_NAME.into());
                        }
                        setname = Some(&argv[i + 1]);
                        i += 2;
                    } else {
                        return Err(format!(
                            "ERR Syntax error in HELLO option '{}'",
                            String::from_utf8_lossy(&argv[i])
                        ));
                    }
                }
                if !conn.authenticated {
                    return Err("NOAUTH HELLO must be called with the client already authenticated, \
                                otherwise the HELLO <proto> AUTH <user> <pass> option can be used to \
                                authenticate the client and select the RESP protocol version at the \
                                same time"
                        .into());
                }
                // only once authenticated, as in Valkey
                if let Some(name) = setname {
                    *conn.info.name.lock() = String::from_utf8_lossy(name).into();
                }
                let s = |v: &str| Reply::bulk(Bytes::from(v.to_string()));
                ok(Reply::Array(vec![
                    s("server"),
                    s("valkey"),
                    s("version"),
                    s(VALKEY_VERSION),
                    s("proto"),
                    Reply::Int(2),
                    s("id"),
                    Reply::Int(i64::try_from(conn.info.id).unwrap_or(i64::MAX)),
                    s("mode"),
                    s("standalone"),
                    s("role"),
                    s("master"),
                    s("modules"),
                    Reply::Array(vec![]),
                ]))
            }
            "quit" => Ok((Reply::Ok, After::Close)),
            "echo" => {
                arity(2, 2)?;
                ok(Reply::bulk(argv[1].clone()))
            }
            "select" => {
                arity(2, 2)?;
                match parse_i64(&argv[1]) {
                    Some(0) => ok(Reply::Ok),
                    Some(_) => Err("ERR DB index is out of range".into()),
                    None => Err(vkv_core::Error::NotInteger.to_string()),
                }
            }
            "time" => {
                let us = self.ks.clock().now_us();
                ok(Reply::Array(vec![
                    Reply::bulk(Bytes::from((us / 1_000_000).to_string())),
                    Reply::bulk(Bytes::from((us % 1_000_000).to_string())),
                ]))
            }
            "client" => self.client(conn, argv).map(|r| (r, After::Continue)),
            "command" => ok(match argv.get(1) {
                Some(sub) if sub.eq_ignore_ascii_case(b"count") => Reply::Int(0),
                _ => Reply::Array(vec![]),
            }),
            "config" => ok(Reply::Array(vec![])),
            "info" => ok(Reply::bulk(Bytes::from(self.info(argv.get(1))))),
            "type" => {
                arity(2, 2)?;
                let t = if self.streams.exists(&argv[1]) {
                    "stream"
                } else if self.keyspaces().exists(&argv[1..2]) > 0 {
                    "string"
                } else {
                    "none"
                };
                ok(Reply::Simple(t.into()))
            }
            "del" | "unlink" | "exists" if argv.len() >= 2 => {
                let (streams, keys): (Vec<&Bytes>, Vec<&Bytes>) =
                    argv[1..].iter().partition(|k| self.streams.exists(k));
                let streams = if name == "exists" {
                    streams.len()
                } else {
                    streams.iter().filter(|k| self.streams.remove(k)).count()
                };
                let mut sub = vec![argv[0].clone()];
                sub.extend(keys.into_iter().cloned());
                let rest = if sub.len() > 1 {
                    self.exec(&sub).await
                } else {
                    Reply::Int(0)
                };
                match rest {
                    Reply::Int(n) => ok(Reply::Int(
                        n.saturating_add(i64::try_from(streams).unwrap_or(i64::MAX)),
                    )),
                    other => ok(other),
                }
            }
            "keys" if argv.len() == 2 => match self.exec(argv).await {
                Reply::Array(mut keys) => {
                    keys.extend(self.streams.keys(&argv[1]).into_iter().map(Reply::bulk));
                    ok(Reply::Array(keys))
                }
                other => ok(other),
            },
            "dbsize" => match self.exec(argv).await {
                Reply::Int(n) => ok(Reply::Int(
                    n.saturating_add(i64::try_from(self.streams.count()).unwrap_or(i64::MAX)),
                )),
                other => ok(other),
            },
            "flushdb" | "flushall" => {
                let mut sub = argv.to_vec();
                sub[0] = Bytes::from_static(b"flushdb");
                let r = self.exec(&sub).await;
                if r == Reply::Ok {
                    self.streams.clear();
                }
                ok(r)
            }
            "xadd" => self.xadd(argv).map(|r| (r, After::Continue)),
            "xlen" => {
                arity(2, 2)?;
                ok(cmd::int(self.streams.len(&argv[1])))
            }
            "xrange" | "xrevrange" => self
                .xrange(name == "xrevrange", argv)
                .map(|r| (r, After::Continue)),
            "xread" => {
                let r = self.xread(argv).await?;
                ok(r)
            }
            _ => {
                let r = self.exec(argv).await;
                ok(r)
            }
        }
    }

    async fn exec(&self, argv: &[Bytes]) -> Reply {
        if let Some(backend) = &self.backend {
            match cmd::parse(argv) {
                Ok(cmd::Parsed::Write(op, kind)) => {
                    return cmd::reply_for(kind, backend.write(op).await);
                }
                Err(e) => return Reply::from(e),
                Ok(cmd::Parsed::Other) => {}
            }
        }
        let Executed { reply, effects } = cmd::exec_in(self.keyspaces(), argv);
        if !effects.is_empty()
            && let Some(sink) = &self.sink
        {
            sink(effects);
        }
        reply
    }

    fn client(&self, conn: &Conn, argv: &[Bytes]) -> Result<Reply, String> {
        let Some(sub) = argv.get(1) else {
            return Err(vkv_core::Error::WrongArity("client".into()).to_string());
        };
        let sub = String::from_utf8_lossy(sub).to_ascii_lowercase();
        let syntax = || vkv_core::Error::Syntax.to_string();
        match sub.as_str() {
            "id" => Ok(Reply::Int(i64::try_from(conn.info.id).unwrap_or(i64::MAX))),
            "setname" if argv.len() == 3 => {
                if !valid_name(&argv[2]) {
                    return Err(INVALID_CLIENT_NAME.into());
                }
                *conn.info.name.lock() = String::from_utf8_lossy(&argv[2]).into();
                Ok(Reply::Ok)
            }
            "getname" => {
                let name = conn.info.name.lock().clone();
                Ok(if name.is_empty() {
                    Reply::Nil
                } else {
                    Reply::bulk(Bytes::from(name))
                })
            }
            "setinfo" if argv.len() == 4 => {
                let option = String::from_utf8_lossy(&argv[2]).to_ascii_lowercase();
                if !matches!(option.as_str(), "lib-name" | "lib-ver") {
                    return Err(format!("ERR Unrecognized option '{option}'"));
                }
                if !valid_name(&argv[3]) {
                    return Err(format!(
                        "ERR {option} cannot contain spaces, newlines or special characters."
                    ));
                }
                let v = String::from_utf8_lossy(&argv[3]).into_owned();
                let mut lib = conn.info.lib.lock();
                if option == "lib-name" {
                    lib.0 = v;
                } else {
                    lib.1 = v;
                }
                Ok(Reply::Ok)
            }
            "info" => Ok(Reply::bulk(Bytes::from(conn.info.line() + "\n"))),
            "list" => {
                let ids: Option<Vec<u64>> = match argv.get(2) {
                    Some(o) if o.eq_ignore_ascii_case(b"id") => Some(
                        argv[3..]
                            .iter()
                            .map(|i| {
                                parse_i64(i)
                                    .and_then(|i| u64::try_from(i).ok())
                                    .filter(|i| *i > 0)
                                    .ok_or_else(|| "ERR Invalid client ID".to_string())
                            })
                            .collect::<Result<_, _>>()?,
                    ),
                    Some(o) if o.eq_ignore_ascii_case(b"type") => None,
                    Some(_) => return Err(syntax()),
                    None => None,
                };
                let clients = self.clients.lock();
                let text: String = clients
                    .values()
                    .filter(|c| ids.as_ref().is_none_or(|ids| ids.contains(&c.id)))
                    .map(|c| c.line() + "\n")
                    .collect();
                Ok(Reply::bulk(Bytes::from(text)))
            }
            "kill" => {
                let victims: Vec<Arc<ClientInfo>> = {
                    let clients = self.clients.lock();
                    match argv.len() {
                        // old form: CLIENT KILL addr:port
                        3 => {
                            let addr = String::from_utf8_lossy(&argv[2]).to_string();
                            let found: Vec<_> = clients
                                .values()
                                .filter(|c| c.addr.to_string() == addr)
                                .cloned()
                                .collect();
                            if found.is_empty() {
                                return Err("ERR No such client".into());
                            }
                            for c in &found {
                                c.kill.notify_one();
                            }
                            return Ok(Reply::Ok);
                        }
                        n if n >= 4 && n % 2 == 0 => {
                            let mut matched: Vec<Arc<ClientInfo>> =
                                clients.values().cloned().collect();
                            for pair in argv[2..].chunks(2) {
                                let (k, v) = (
                                    String::from_utf8_lossy(&pair[0]).to_ascii_lowercase(),
                                    &pair[1],
                                );
                                match k.as_str() {
                                    "id" => {
                                        let id = parse_i64(v)
                                            .and_then(|i| u64::try_from(i).ok())
                                            .filter(|i| *i > 0)
                                            .ok_or("ERR client-id should be greater than 0")?;
                                        matched.retain(|c| c.id == id);
                                    }
                                    "addr" => {
                                        let a = String::from_utf8_lossy(v).to_string();
                                        matched.retain(|c| c.addr.to_string() == a);
                                    }
                                    "laddr" => {
                                        let a = String::from_utf8_lossy(v).to_string();
                                        matched.retain(|c| c.laddr.to_string() == a);
                                    }
                                    "skipme" => {
                                        if v.eq_ignore_ascii_case(b"yes") {
                                            matched.retain(|c| c.id != conn.info.id);
                                        }
                                    }
                                    _ => return Err(syntax()),
                                }
                            }
                            matched
                        }
                        _ => return Err(syntax()),
                    }
                };
                for c in &victims {
                    c.kill.notify_one();
                }
                Ok(cmd::int(victims.len()))
            }
            "no-evict" | "no-touch" => Ok(Reply::Ok),
            _ => Err(format!("ERR unknown subcommand '{sub}'. Try CLIENT HELP.")),
        }
    }

    fn info(&self, section: Option<&Bytes>) -> String {
        let mut st = self.ks.stats();
        if let Some(local) = &self.local {
            let l = local.stats();
            st.keys += l.keys;
            st.deleted += l.deleted;
            st.memory += l.memory;
            st.hits += l.hits;
            st.misses += l.misses;
            st.expired += l.expired;
            st.evicted += l.evicted;
        }
        let section = section.map(|s| String::from_utf8_lossy(s).to_ascii_lowercase());
        let want = |s: &str| {
            section
                .as_deref()
                .is_none_or(|w| w == s || w == "all" || w == "everything" || w == "default")
        };
        let mut out = String::new();
        if want("server") {
            let _ = write!(
                out,
                "# Server\r\nredis_version:{REDIS_VERSION}\r\nvalkey_version:{VALKEY_VERSION}\r\n\
                 server_name:vkv\r\nvkv_version:{}\r\nredis_mode:standalone\r\nuptime_in_seconds:{}\r\n\r\n",
                env!("CARGO_PKG_VERSION"),
                self.started.elapsed().as_secs()
            );
        }
        if want("clients") {
            let _ = write!(
                out,
                "# Clients\r\nconnected_clients:{}\r\n\r\n",
                self.connected.load(Ordering::Relaxed)
            );
        }
        if want("memory") {
            let _ = write!(
                out,
                "# Memory\r\nused_memory:{}\r\nmaxmemory:{}\r\nmaxmemory_policy:{}\r\n\r\n",
                st.memory,
                self.ks.config().max_memory,
                match self.ks.config().eviction {
                    vkv_core::Eviction::NoEviction => "noeviction",
                    vkv_core::Eviction::AllKeysLru => "allkeys-lru",
                }
            );
        }
        if want("stats") {
            let _ = write!(
                out,
                "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\n\
                 keyspace_hits:{}\r\nkeyspace_misses:{}\r\nexpired_keys:{}\r\nevicted_keys:{}\r\n\
                 deleted_markers:{}\r\n\r\n",
                self.total_connections.load(Ordering::Relaxed),
                self.total_commands.load(Ordering::Relaxed),
                st.hits,
                st.misses,
                st.expired,
                st.evicted,
                st.deleted,
            );
        }
        if want("replication") {
            out += "# Replication\r\nrole:master\r\nconnected_slaves:0\r\n\r\n";
        }
        if want("keyspace") {
            out += "# Keyspace\r\n";
            let keys = st.keys + self.streams.count();
            if keys > 0 {
                let _ = write!(out, "db0:keys={keys},expires=0,avg_ttl=0\r\n");
            }
        }
        out
    }

    fn xadd(&self, argv: &[Bytes]) -> Result<Reply, String> {
        if argv.len() < 5 {
            return Err(vkv_core::Error::WrongArity("xadd".into()).to_string());
        }
        let key = &argv[1];
        if self.keyspaces().exists(&argv[1..2]) > 0 {
            return Err("WRONGTYPE Operation against a key holding the wrong kind of value".into());
        }
        let mut i = 2;
        let mut nomkstream = false;
        let mut maxlen = None;
        loop {
            let a = &argv[i];
            if a.eq_ignore_ascii_case(b"nomkstream") {
                nomkstream = true;
                i += 1;
            } else if a.eq_ignore_ascii_case(b"maxlen") {
                i += 1;
                if argv
                    .get(i)
                    .is_some_and(|a| &a[..] == b"~" || &a[..] == b"=")
                {
                    i += 1;
                }
                let n = argv
                    .get(i)
                    .and_then(|a| parse_i64(a))
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| "ERR The MAXLEN argument must be >= 0.".to_string())?;
                maxlen = Some(n);
                i += 1;
                if argv
                    .get(i)
                    .is_some_and(|a| a.eq_ignore_ascii_case(b"limit"))
                {
                    i += 2; // approximate trimming limit: trimming is always exact here
                }
            } else {
                break;
            }
            if i >= argv.len() {
                return Err(vkv_core::Error::WrongArity("xadd".into()).to_string());
            }
        }
        let id = match &argv[i][..] {
            b"*" => IdSpec::Auto,
            raw => match raw.strip_suffix(b"-*") {
                Some(ms) => IdSpec::AutoSeq(
                    std::str::from_utf8(ms)
                        .ok()
                        .and_then(|m| m.parse().ok())
                        .ok_or_else(|| crate::streams::StreamError::InvalidId.to_string())?,
                ),
                None => IdSpec::Explicit(
                    StreamId::parse(raw, 0)
                        .ok_or_else(|| crate::streams::StreamError::InvalidId.to_string())?,
                ),
            },
        };
        let fields = &argv[i + 1..];
        if fields.is_empty() || !fields.len().is_multiple_of(2) {
            return Err(vkv_core::Error::WrongArity("xadd".into()).to_string());
        }
        match self.streams.add(
            key,
            nomkstream,
            maxlen,
            id,
            fields.to_vec(),
            self.ks.clock().now_ms(),
        ) {
            Ok(Some(id)) => Ok(Reply::bulk(Bytes::from(id.to_string()))),
            Ok(None) => Ok(Reply::Nil),
            Err(e) => Err(e.to_string()),
        }
    }

    fn xrange(&self, rev: bool, argv: &[Bytes]) -> Result<Reply, String> {
        let cmd = if rev { "xrevrange" } else { "xrange" };
        if argv.len() != 4 && argv.len() != 6 {
            return Err(vkv_core::Error::WrongArity(cmd.into()).to_string());
        }
        let bound = |a: &Bytes, low: bool| -> Result<StreamId, String> {
            match &a[..] {
                b"-" => Ok(StreamId::MIN),
                b"+" => Ok(StreamId::MAX),
                raw => StreamId::parse(raw, if low { 0 } else { u64::MAX })
                    .ok_or_else(|| crate::streams::StreamError::InvalidId.to_string()),
            }
        };
        // XREVRANGE key end start
        let (start, end) = if rev {
            (bound(&argv[3], true)?, bound(&argv[2], false)?)
        } else {
            (bound(&argv[2], true)?, bound(&argv[3], false)?)
        };
        let count = match argv.get(4) {
            None => usize::MAX,
            Some(c) if c.eq_ignore_ascii_case(b"count") => {
                let n = parse_i64(&argv[5]).ok_or(vkv_core::Error::NotInteger.to_string())?;
                usize::try_from(n).unwrap_or(0)
            }
            Some(_) => return Err(vkv_core::Error::Syntax.to_string()),
        };
        let entries = self.streams.range(&argv[1], start, end, count, rev);
        Ok(Reply::Array(entries.iter().map(entry_reply).collect()))
    }

    async fn xread(&self, argv: &[Bytes]) -> Result<Reply, String> {
        let mut count = usize::MAX;
        let mut block: Option<u64> = None;
        let mut i = 1;
        while i < argv.len() {
            let a = &argv[i];
            if a.eq_ignore_ascii_case(b"count") && i + 1 < argv.len() {
                let n = parse_i64(&argv[i + 1]).ok_or(vkv_core::Error::NotInteger.to_string())?;
                count = usize::try_from(n).unwrap_or(0).max(1);
                i += 2;
            } else if a.eq_ignore_ascii_case(b"block") && i + 1 < argv.len() {
                let ms = parse_i64(&argv[i + 1])
                    .ok_or("ERR timeout is not an integer or out of range")?;
                let Ok(ms) = u64::try_from(ms) else {
                    return Err("ERR timeout is negative".into());
                };
                block = Some(ms);
                i += 2;
            } else if a.eq_ignore_ascii_case(b"streams") {
                i += 1;
                break;
            } else {
                return Err(vkv_core::Error::Syntax.to_string());
            }
        }
        let rest = &argv[i.min(argv.len())..];
        if rest.is_empty() || !rest.len().is_multiple_of(2) {
            return Err("ERR Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified.".into());
        }
        let (keys, ids) = rest.split_at(rest.len() / 2);
        let after: Vec<StreamId> = keys
            .iter()
            .zip(ids)
            .map(|(k, id)| match &id[..] {
                b"$" => Ok(self.streams.last_id(k)),
                raw => StreamId::parse(raw, 0)
                    .ok_or_else(|| crate::streams::StreamError::InvalidId.to_string()),
            })
            .collect::<Result<_, _>>()?;

        let deadline = block
            .filter(|ms| *ms > 0)
            .map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms));
        loop {
            // register for wake-ups before looking, so an XADD in between is not missed
            let changed = self.streams.changed();
            tokio::pin!(changed);
            changed.as_mut().enable();

            let found: Vec<Reply> = keys
                .iter()
                .zip(&after)
                .filter_map(|(k, after)| {
                    let entries = self.streams.read_after(k, *after, count);
                    (!entries.is_empty()).then(|| {
                        Reply::Array(vec![
                            Reply::bulk(k.clone()),
                            Reply::Array(entries.iter().map(entry_reply).collect()),
                        ])
                    })
                })
                .collect();
            if !found.is_empty() {
                return Ok(Reply::Array(found));
            }
            match (block, deadline) {
                (None, _) => return Ok(Reply::Nil),
                (Some(_), None) => changed.await, // BLOCK 0: forever
                (Some(_), Some(deadline)) => {
                    if tokio::time::timeout_at(deadline, changed).await.is_err() {
                        return Ok(Reply::Nil);
                    }
                }
            }
        }
    }
}
