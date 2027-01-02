use std::borrow::Cow;
use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use bytes::Bytes;
use rand::RngCore;
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};

use crate::config::{PermissionsConfig, ServerConfig, WebsocketConfig, WriteTimeoutPolicy};
use crate::nkey;
use crate::protocol::{Command, ParseCommandError, control_arg_len, parse_command};
use crate::subject::{
    contains_wildcard, filter_covers, is_valid_literal_subject, is_valid_subject,
    subject_matches_filter,
};
use crate::sublist::{Sublist, SublistStats};
use crate::tls::{
    BuiltTls, build_tls, go_cipher_suite_name, pinned_certificate_matches, tls_peer_cert_info,
};
use crate::websocket::{self, BoxedRead, BoxedWrite};

/// Upstream release whose behavior this implementation is traced against.
pub const TARGET_NATS_VERSION: &str = "2.15.4";
/// Build metadata reported by the fixed upstream Windows reference binary.
const TARGET_NATS_GIT_COMMIT: &str = "0045630";
const TARGET_NATS_GO_VERSION: &str = "go1.27.5";
/// Version of this Rust implementation.
pub const NATS_RS_VERSION: &str = env!("CARGO_PKG_VERSION");

const OK: &[u8] = b"+OK\r\n";
const PONG: &[u8] = b"PONG\r\n";
const PING: &[u8] = b"PING\r\n";
const FIRST_CLIENT_PING_INTERVAL: Duration = Duration::from_secs(2);

/// Entry point for starting the server.
pub struct Server;

impl Server {
    pub async fn start(config: ServerConfig) -> io::Result<RunningServer> {
        RunningServer::start(config).await
    }
}

/// Handle to a running listener. Dropping it triggers shutdown.
pub struct RunningServer {
    addr: SocketAddr,
    monitor_addr: Option<SocketAddr>,
    websocket_addr: Option<SocketAddr>,
    shutdown: Option<watch::Sender<bool>>,
    task: Option<JoinHandle<()>>,
}

impl RunningServer {
    pub async fn start(mut config: ServerConfig) -> io::Result<Self> {
        // `setDefaults` in upstream opts.go normalizes zero values.
        if config.ping_interval.is_zero() {
            config.ping_interval = Duration::from_secs(120);
        }
        if config.max_pings_out == 0 {
            config.max_pings_out = 2;
        }
        if config.auth_timeout.is_zero() {
            config.auth_timeout = Duration::from_secs(2);
        }
        if config.max_connections == 0 {
            config.max_connections = 64 * 1024;
        }
        if config.max_pending == 0 {
            config.max_pending = 64 * 1024 * 1024;
        }
        if config.write_deadline.is_zero() {
            config.write_deadline = Duration::from_secs(10);
        }
        if config.max_payload as i64 > config.max_pending {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "max_payload ({}) cannot be higher than max_pending ({})",
                    config.max_payload, config.max_pending
                ),
            ));
        }
        if let Some(name) = config.server_name.as_deref() {
            if name.chars().any(char::is_whitespace) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "server name cannot contain spaces",
                ));
            }
        }
        if config.max_control_line == 0 || config.max_connect_line == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "control line limits must be greater than zero",
            ));
        }

        let socket_addr = SocketAddr::new(config.addr, config.port);
        let listener = TcpListener::bind(socket_addr).await?;
        let addr = listener.local_addr()?;
        let monitor_listener = match config.http_port {
            0 => None,
            -1 => Some(TcpListener::bind(SocketAddr::new(config.addr, 0)).await?),
            port if port > 0 && port <= u16::MAX as i64 => {
                Some(TcpListener::bind(SocketAddr::new(config.addr, port as u16)).await?)
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "http_port must be -1..65535",
                ));
            }
        };
        let monitor_addr = match monitor_listener.as_ref() {
            Some(listener) => Some(listener.local_addr()?),
            None => None,
        };
        let websocket_listener = match config.websocket.as_ref() {
            Some(websocket) if websocket.port != 0 => {
                websocket::validate_websocket_options(websocket)
                    .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
                config
                    .validate_websocket_auth()
                    .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
                if websocket.tls.is_none() && !websocket.no_tls {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "websocket requires TLS configuration",
                    ));
                }
                let port = match websocket.port {
                    -1 => 0,
                    port @ 1..=65535 => port as u16,
                    _ => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "websocket.port must be -1 or 0..=65535",
                        ));
                    }
                };
                Some(TcpListener::bind(SocketAddr::new(websocket.host, port)).await?)
            }
            _ => None,
        };
        let websocket_addr = match websocket_listener.as_ref() {
            Some(listener) => Some(listener.local_addr()?),
            None => None,
        };
        if let (Some(websocket), Some(addr)) = (config.websocket.as_ref(), websocket_addr) {
            websocket_connect_urls(websocket, addr.port())
                .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
        }
        let server_id = encode_nkey(13 << 3);
        let server_name = match config.server_name.as_deref() {
            Some(name) if !name.is_empty() => name.to_owned(),
            _ => server_id.clone(),
        };
        let host = config.addr.to_string();
        let tls = match config.tls.as_ref() {
            Some(tls_config) => Some(build_tls(tls_config)?),
            None => None,
        };
        // Upstream `WebsocketOpts.TLSConfig` is independent from the global
        // client TLS configuration and is only built when the listener exists.
        let websocket_tls = if websocket_listener.is_some() {
            match config
                .websocket
                .as_ref()
                .and_then(|websocket| websocket.tls.as_ref())
            {
                Some(tls_config) => Some(build_tls(tls_config)?),
                None => None,
            }
        } else {
            None
        };
        // JetStream installs one additional `$JS.API.>` service-import
        // subscription on the default account before any client connects.
        let g_sublist_seed = if config.jetstream { 5 } else { 4 };
        let file_store_path = if config.jetstream {
            config
                .store_dir
                .as_ref()
                .map(|dir| dir.join("jetstream").join("nats-rs-state-v1.json"))
        } else {
            None
        };
        let mut state = State::new(g_sublist_seed, file_store_path)?;
        state.js_ack_format_v2 = config
            .feature_flags
            .get("js_ack_fc_v2")
            .copied()
            .unwrap_or(false);
        state.jetstream_domain = config.jetstream_domain.clone();
        let shared = Arc::new(ServerShared {
            config,
            server_id,
            server_name,
            host,
            port: addr.port(),
            tls,
            websocket_tls,
            state: Mutex::new(state),
            start_wall: SystemTime::now(),
            monitor_addr,
            websocket_addr,
            slow_consumers: Arc::new(AtomicU64::new(0)),
            slow_consumer_clients: Arc::new(AtomicU64::new(0)),
            stalled_clients: Arc::new(AtomicU64::new(0)),
            stale_connections: Arc::new(AtomicU64::new(0)),
            stale_connection_clients: Arc::new(AtomicU64::new(0)),
            http_req_stats: Mutex::new(HashMap::new()),
        });
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let accept_shared = shared.clone();
        let accept_shutdown = shutdown_rx.clone();
        let monitor_shared = shared.clone();
        let maintenance_shared = shared.clone();
        let shutdown_shared = shared.clone();
        let maintenance_shutdown = shutdown_rx.clone();
        let websocket_shared = shared.clone();
        let websocket_shutdown = shutdown_rx.clone();
        let maintenance_enabled = shared.config.jetstream;
        let task = tokio::spawn(async move {
            let mut tasks = JoinSet::new();
            tasks.spawn(accept_loop(listener, accept_shared, accept_shutdown));
            if let Some(listener) = monitor_listener {
                tasks.spawn(async move {
                    monitor_loop(listener, monitor_shared, shutdown_rx).await;
                });
            }
            if let Some(listener) = websocket_listener {
                tasks.spawn(websocket_accept_loop(
                    listener,
                    websocket_shared,
                    websocket_shutdown,
                ));
            }
            if maintenance_enabled {
                tasks.spawn(js_push_maintenance_loop(
                    maintenance_shared,
                    maintenance_shutdown,
                ));
            }
            while tasks.join_next().await.is_some() {}
            // A request-path persistence failure may still be inside its
            // retry backoff when a graceful shutdown arrives. Give that dirty
            // state one final synchronous attempt after the tasks stopped.
            let mut state = lock_state(&shutdown_shared.state);
            if state.file_persist_pending {
                state.persist_file_streams();
            }
        });
        Ok(Self {
            addr,
            monitor_addr,
            websocket_addr,
            shutdown: Some(shutdown_tx),
            task: Some(task),
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn monitor_addr(&self) -> Option<SocketAddr> {
        self.monitor_addr
    }

    pub fn websocket_addr(&self) -> Option<SocketAddr> {
        self.websocket_addr
    }

    /// Signal all connection tasks and wait for the listener task to drain.
    pub async fn shutdown(mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(true);
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(true);
        }
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

fn join_host_port(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn websocket_advertise_url(advertise: &str, default_port: u16) -> Result<String, String> {
    let text = advertise.trim();
    let (host, port_text) = if let Some(rest) = text.strip_prefix('[') {
        let Some(close) = rest.find(']') else {
            return Err(format!("invalid websocket.advertise: {advertise:?}"));
        };
        let host = &rest[..close];
        let after = &rest[close + 1..];
        if after.is_empty() {
            (host, None)
        } else if let Some(port) = after.strip_prefix(':') {
            (host, Some(port))
        } else {
            return Err(format!("invalid websocket.advertise: {advertise:?}"));
        }
    } else {
        let colons = text.matches(':').count();
        if colons == 0 {
            (text, None)
        } else if colons == 1 {
            let (host, port) = text.split_once(':').expect("one colon");
            (host, Some(port))
        } else {
            return Err(format!("invalid websocket.advertise: {advertise:?}"));
        }
    };
    let port = match port_text {
        None => default_port,
        Some(port) => {
            let parsed: i64 = port
                .trim()
                .parse()
                .map_err(|_| format!("invalid websocket.advertise port in {advertise:?}"))?;
            if !(-1..=65_535).contains(&parsed) {
                return Err(format!("invalid websocket.advertise port in {advertise:?}"));
            }
            if parsed == 0 || parsed == -1 {
                default_port
            } else {
                parsed as u16
            }
        }
    };
    let host = host.trim();
    if host.is_empty() {
        return Err(format!("invalid websocket.advertise host in {advertise:?}"));
    }
    Ok(join_host_port(host, port))
}

fn websocket_connect_urls(
    websocket: &WebsocketConfig,
    actual_port: u16,
) -> Result<Vec<String>, String> {
    if let Some(advertise) = websocket
        .advertise
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return Ok(vec![websocket_advertise_url(advertise, actual_port)?]);
    }
    if websocket.host.is_unspecified() {
        // Upstream enumerates non-local interface IPs when host is 0.0.0.0/::;
        // this subset currently emits no connect_urls in that case.
        return Ok(Vec::new());
    }
    Ok(vec![join_host_port(
        &websocket.host.to_string(),
        actual_port,
    )])
}

struct ServerShared {
    config: ServerConfig,
    server_id: String,
    server_name: String,
    host: String,
    port: u16,
    tls: Option<BuiltTls>,
    websocket_tls: Option<BuiltTls>,
    state: Mutex<State>,
    start_wall: SystemTime,
    monitor_addr: Option<SocketAddr>,
    websocket_addr: Option<SocketAddr>,
    slow_consumers: Arc<AtomicU64>,
    slow_consumer_clients: Arc<AtomicU64>,
    stalled_clients: Arc<AtomicU64>,
    stale_connections: Arc<AtomicU64>,
    stale_connection_clients: Arc<AtomicU64>,
    http_req_stats: Mutex<HashMap<String, u64>>,
}

#[derive(Serialize)]
struct InfoJson<'a> {
    server_id: &'a str,
    server_name: &'a str,
    version: &'a str,
    proto: i32,
    host: &'a str,
    port: u16,
    headers: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    auth_required: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tls_required: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tls_verify: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tls_available: Option<bool>,
    max_payload: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    client_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    client_ip: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    connect_info: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    remote_account: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    nonce: Option<&'a str>,
}

impl ServerShared {
    fn info_bytes(
        &self,
        client_id: u64,
        client_ip: &str,
        connect_info: bool,
        nonce: Option<&str>,
        is_websocket: bool,
        tls_first_override: bool,
    ) -> Bytes {
        if is_websocket {
            if let (Some(websocket), Some(addr)) =
                (self.config.websocket.as_ref(), self.websocket_addr)
            {
                let host = websocket.host.to_string();
                return self.info_bytes_at(
                    client_id,
                    client_ip,
                    connect_info,
                    &host,
                    addr.port(),
                    nonce,
                    true,
                    tls_first_override,
                );
            }
        }
        self.info_bytes_at(
            client_id,
            client_ip,
            connect_info,
            &self.host,
            self.port,
            nonce,
            is_websocket,
            tls_first_override,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn info_bytes_at(
        &self,
        client_id: u64,
        client_ip: &str,
        connect_info: bool,
        host: &str,
        port: u16,
        nonce: Option<&str>,
        is_websocket: bool,
        tls_first_override: bool,
    ) -> Bytes {
        let global_auth_required = self.config.auth_required();
        let websocket_override = self
            .config
            .websocket
            .as_ref()
            .is_some_and(|websocket| websocket.auth_override());
        let auth_required = if is_websocket {
            if connect_info {
                global_auth_required
            } else {
                global_auth_required || websocket_override
            }
        } else {
            global_auth_required
                && self
                    .config
                    .no_auth_user
                    .as_deref()
                    .is_none_or(str::is_empty)
        };
        let active_tls = if is_websocket {
            self.websocket_tls.as_ref()
        } else {
            self.tls.as_ref()
        };
        let tls_required_active = if is_websocket {
            active_tls.is_some()
        } else {
            active_tls.is_some() && (tls_first_override || !self.config.allow_non_tls)
        };
        let tls_available_active = if is_websocket {
            active_tls.is_some()
        } else {
            // Upstream keeps TLSAvailable set whenever allow_non_tls made the
            // initial TLSRequired false; a TLS-first override only forces
            // TLSRequired, it does not clear TLSAvailable.
            active_tls.is_some() && self.config.allow_non_tls
        };
        let info = InfoJson {
            server_id: &self.server_id,
            server_name: &self.server_name,
            version: TARGET_NATS_VERSION,
            proto: 1,
            host,
            port,
            headers: true,
            auth_required: auth_required.then_some(true),
            tls_required: tls_required_active.then_some(true),
            // Upstream `generateClientInfoJSON` overrides only TLSRequired and
            // TLSAvailable for WebSocket clients; TLSVerify remains the
            // server-wide client TLS verification flag.
            tls_verify: self
                .tls
                .as_ref()
                .filter(|tls| tls.verify_client)
                .map(|_| true),
            tls_available: tls_available_active.then_some(true),
            max_payload: self.config.max_payload,
            client_id: Some(client_id),
            client_ip: Some(client_ip),
            connect_info: connect_info.then_some(true),
            remote_account: connect_info.then_some("$G"),
            nonce: (!connect_info).then_some(nonce).flatten(),
        };
        let json = serde_json::to_string(&info).expect("INFO serialization cannot fail");
        // Upstream `generateInfoJSON` joins INFO, JSON, and CRLF with a
        // single space, producing the trailing space observed on the wire.
        Bytes::from(format!("INFO {json} \r\n"))
    }

    fn max_line_bytes(&self) -> usize {
        self.config
            .max_connect_line
            .max(self.config.max_control_line)
            .saturating_add(64)
    }
}

fn lock_state(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Upstream assigns the first external client cid 5 after four internal
/// system/account clients. `State.next_cid` starts from zero, so monitoring
/// surfaces add this display offset (and `/connz?cid=` maps it back).
const INTERNAL_CLIENT_CID_OFFSET: u64 = 5;

fn display_client_cid(id: u64) -> u64 {
    id.saturating_add(INTERNAL_CLIENT_CID_OFFSET)
}

fn internal_client_cid(display: u64) -> Option<u64> {
    display.checked_sub(INTERNAL_CLIENT_CID_OFFSET)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClosedReason {
    ClientClosed,
    AuthenticationTimeout,
    AuthenticationFailure,
    TlsHandshakeFailure,
    WriteError,
    ReadError,
    StaleConnection,
    SlowConsumerPendingBytes,
    SlowConsumerWriteDeadline,
    ProtocolViolation,
    BadClientProtocolVersion,
    MaxConnectionsExceeded,
    MaxPayloadExceeded,
    MaxControlLineExceeded,
    NoRespondersRequiresHeaders,
    ServerShutdown,
}

impl ClosedReason {
    const fn text(self) -> &'static str {
        match self {
            Self::ClientClosed => "Client Closed",
            Self::AuthenticationTimeout => "Authentication Timeout",
            Self::AuthenticationFailure => "Authentication Failure",
            Self::TlsHandshakeFailure => "TLS Handshake Failure",
            Self::WriteError => "Write Error",
            Self::ReadError => "Read Error",
            Self::StaleConnection => "Stale Connection",
            Self::SlowConsumerPendingBytes => "Slow Consumer (Pending Bytes)",
            Self::SlowConsumerWriteDeadline => "Slow Consumer (Write Deadline)",
            Self::ProtocolViolation => "Protocol Violation",
            Self::BadClientProtocolVersion => "Bad Client Protocol Version",
            Self::MaxConnectionsExceeded => "Maximum Connections Exceeded",
            Self::MaxPayloadExceeded => "Maximum Message Payload Exceeded",
            Self::MaxControlLineExceeded => "Maximum Control Line Exceeded",
            Self::NoRespondersRequiresHeaders => "No Responders Requires Headers",
            Self::ServerShutdown => "Server Shutdown",
        }
    }
}

#[derive(Clone)]
struct TlsConnInfo {
    version: String,
    cipher: String,
    peer_certificates: Vec<Vec<u8>>,
    tls_first: bool,
}

#[derive(Clone)]
struct StallGate {
    closed: watch::Sender<bool>,
}

struct StallWait {
    target: Arc<ClientShared>,
    gate: Arc<StallGate>,
    pending: u64,
    max_pending: u64,
}

#[derive(Clone)]
struct QueueChoice {
    group: Vec<u64>,
    start: usize,
}

#[derive(Clone)]
struct ClientSubscriptionSnapshot {
    subject: String,
    queue: Option<String>,
    sid: String,
    delivered: u64,
    max: u64,
}

/// Snapshot retained by the fixed-size closed-client ring for
/// `/connz?state=closed` and `/connz?state=any`.
#[derive(Clone)]
struct ClosedClientRecord {
    cid: u64,
    is_websocket: bool,
    ip: String,
    port: u16,
    start_wall: SystemTime,
    last_activity_wall: SystemTime,
    stop_wall: SystemTime,
    reason: &'static str,
    uptime: Duration,
    idle: Duration,
    in_msgs: u64,
    out_msgs: u64,
    in_bytes: u64,
    out_bytes: u64,
    name: Option<String>,
    lang: Option<String>,
    version: Option<String>,
    authorized_user: Option<String>,
    subscriptions: Vec<ClientSubscriptionSnapshot>,
    pending_bytes: u64,
    rtt_nanos: u64,
    stalls: u64,
    tls_info: Option<TlsConnInfo>,
}

impl ClosedClientRecord {
    fn from_client(
        client: &ClientShared,
        subscriptions: Vec<ClientSubscriptionSnapshot>,
        reason: ClosedReason,
        stop_wall: SystemTime,
    ) -> Self {
        let last_in = *client
            .last_in
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let last_activity_wall =
            client.start_wall + last_in.saturating_duration_since(client.start_instant);
        let meta = client
            .meta
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        Self {
            cid: client.id,
            is_websocket: client.is_websocket,
            ip: client.peer.ip().to_string(),
            port: client.peer.port(),
            start_wall: client.start_wall,
            last_activity_wall,
            stop_wall,
            reason: reason.text(),
            uptime: stop_wall
                .duration_since(client.start_wall)
                .unwrap_or_default(),
            idle: stop_wall
                .duration_since(last_activity_wall)
                .unwrap_or_default(),
            in_msgs: client.in_msgs.load(Ordering::Relaxed),
            out_msgs: client.out_msgs.load(Ordering::Relaxed),
            in_bytes: client.in_bytes.load(Ordering::Relaxed),
            out_bytes: client.out_bytes.load(Ordering::Relaxed),
            name: meta.name.filter(|value| !value.is_empty()),
            lang: meta.lang.filter(|value| !value.is_empty()),
            version: meta.version.filter(|value| !value.is_empty()),
            authorized_user: client.raw_auth_user(),
            subscriptions,
            pending_bytes: client.pending_bytes.load(Ordering::Relaxed),
            rtt_nanos: client.rtt_nanos.load(Ordering::Relaxed),
            stalls: client.stalls.load(Ordering::Relaxed),
            // Upstream `saveClosedClient` fills ConnInfo with `auth=false`,
            // so closed records retain TLS version/cipher/TLS-first but never
            // the peer certificate chain.
            tls_info: client.tls_info().map(|mut info| {
                info.peer_certificates.clear();
                info
            }),
        }
    }
}

#[derive(Default)]
struct State {
    clients: HashMap<u64, ClientRecord>,
    closed_clients: VecDeque<ClosedClientRecord>,
    subs: HashMap<u64, Subscription>,
    sublist: Sublist,
    next_cid: u64,
    next_sub_id: u64,
    stats: ServerStats,
    total_connections: u64,
    js_streams: HashMap<String, JsStream>,
    /// Whether any `$JS.API.*` request reached the in-memory JetStream
    /// handler. `/jsz` S39 only aligns the pristine account before API use.
    js_api_activity: bool,
    /// Successful/error JSON `$JS.API.*` responses accounted like upstream
    /// `jsAccount.apiTotal/apiErrors`. `exact=false` after a DIRECT.GET path
    /// whose header-only internal reply is not part of this counter subset.
    js_api_total: u64,
    js_api_errors: u64,
    js_api_metrics_exact: bool,
    /// Cached `feature_flags.js_ack_fc_v2`: when enabled, generated ACK reply
    /// subjects use the upstream v2 domain/account format. Parsing accepts
    /// both v1 and v2 regardless of this flag, matching upstream.
    js_ack_format_v2: bool,
    /// JetStream domain used as the v2 ACK domain token ("_" when empty).
    jetstream_domain: String,
    js_pull_waiters: HashMap<(String, String), VecDeque<JsPullWaiter>>,
    /// Durable snapshot for the currently implemented single-node file-storage
    /// subset. Request paths attempt an atomic write after accepted changes,
    /// the maintenance tick saves delivery-state changes, and startup reloads
    /// before accepting clients.
    file_store_path: Option<PathBuf>,
    /// A failed write stays pending so maintenance retries even when no later
    /// delivery or API mutation changes the revision again.
    file_persist_pending: bool,
    /// Bound repeated maintenance retries while storage remains unavailable.
    file_persist_retry_at: Option<tokio::time::Instant>,
    file_persist_failures: u32,
}

#[derive(Clone)]
struct JsPullWaiter {
    reply: String,
    remaining: usize,
    remaining_bytes: u64,
    min_pending: i64,
    min_ack_pending: i64,
    overflow_group: Option<String>,
    expires_at: Option<tokio::time::Instant>,
    no_wait: bool,
    idle_heartbeat: Duration,
    next_heartbeat: Option<tokio::time::Instant>,
}

impl State {
    fn new(g_sublist_seed: u32, file_store_path: Option<PathBuf>) -> io::Result<Self> {
        let mut state = Self::default();
        // Default `$G` owns four service-import subscriptions from `$SYS`
        // (five with JetStream's `$JS.API.>` import) before any client
        // connects. They are not deliverable client entries in this
        // implementation, but upstream counts them on the account sublist
        // (count/inserts/genid = seed with an empty front cache).
        state.sublist.seed_virtual_subscriptions(g_sublist_seed);
        state.js_api_metrics_exact = true;
        state.file_store_path = file_store_path;
        state.load_file_streams()?;
        Ok(state)
    }

    fn load_file_streams(&mut self) -> io::Result<()> {
        let Some(path) = self.file_store_path.as_ref() else {
            return Ok(());
        };
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => {
                let message = format!(
                    "cannot read file stream snapshot {}: {error}",
                    path.display()
                );
                eprintln!("[ERR] {message}");
                return Err(io::Error::new(error.kind(), message));
            }
        };
        let snapshot: PersistedFileState = match serde_json::from_slice(&bytes) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                let message = format!(
                    "cannot decode file stream snapshot {}: {error}",
                    path.display()
                );
                eprintln!("[ERR] {message}");
                return Err(io::Error::new(io::ErrorKind::InvalidData, message));
            }
        };
        if snapshot.version != 1 {
            let message = format!(
                "unsupported file stream snapshot version {}",
                snapshot.version
            );
            eprintln!("[ERR] {message}");
            return Err(io::Error::new(io::ErrorKind::InvalidData, message));
        }
        for (name, saved) in snapshot.streams {
            if saved.config.get("storage").and_then(Value::as_str) != Some("file") {
                continue;
            }
            let rate_burst = saved
                .config
                .get("max_msg_size")
                .and_then(Value::as_i64)
                .filter(|size| *size > 0)
                .map(|size| size as f64)
                .unwrap_or(1_048_576.0);
            let messages = saved
                .messages
                .into_iter()
                .map(|message| {
                    let published_at = js_rfc3339_to_instant(&message.time)
                        .unwrap_or_else(tokio::time::Instant::now);
                    (
                        message.seq,
                        JsMessage {
                            subject: message.subject,
                            seq: message.seq,
                            data: message.data,
                            headers: message.headers,
                            time: message.time,
                            published_at,
                        },
                    )
                })
                .collect();
            let dedup = js_rebuild_file_dedup(&saved.config, &messages);
            let last_msg_id = saved.last_msg_id.unwrap_or_else(|| {
                messages
                    .values()
                    .next_back()
                    .and_then(|message| js_header_value(message.headers.as_deref(), "Nats-Msg-Id"))
                    .unwrap_or("")
                    .to_owned()
            });
            let consumers = saved
                .consumers
                .into_iter()
                .map(|saved| {
                    let pending = saved
                        .pending
                        .into_iter()
                        .map(|pending| {
                            (
                                pending.stream_seq,
                                JsPending {
                                    consumer_seq: pending.consumer_seq,
                                    first_consumer_seq: pending.first_consumer_seq,
                                    deliveries: pending.deliveries,
                                    delivered_at: js_unix_ms_to_instant(
                                        pending.delivered_at_unix_ms,
                                    ),
                                    redeliver_at: pending
                                        .redeliver_at_unix_ms
                                        .map(js_unix_ms_to_instant),
                                    exhausted: pending.exhausted,
                                    store_pending: pending.store_pending,
                                },
                            )
                        })
                        .collect();
                    let pause_woken = !js_pause_deadline(&saved.config)
                        .is_some_and(|deadline| time::OffsetDateTime::now_utc() < deadline);
                    let loaded_flow_control =
                        saved.config.get("flow_control").and_then(Value::as_bool) == Some(true);
                    (
                        saved.name.clone(),
                        JsConsumer {
                            name: saved.name,
                            config: saved.config,
                            created: saved.created,
                            push_bound: false,
                            filter_subjects: saved.filter_subjects,
                            next_seq: saved.next_seq,
                            skip_list: saved.skip_list,
                            skip_resume: saved.skip_resume,
                            delivered_stream_seq: saved.delivered_stream_seq,
                            delivered_consumer_seq: saved.delivered_consumer_seq,
                            last_active: saved.last_active,
                            ack_floor_stream_seq: saved.ack_floor_stream_seq,
                            ack_floor_consumer_seq: saved.ack_floor_consumer_seq,
                            ack_last_active: saved.ack_last_active,
                            pending,
                            waiting_count: 0,
                            pause_woken,
                            next_push_heartbeat: None,
                            flow_control: loaded_flow_control,
                            flow_limit_bytes: if loaded_flow_control {
                                32 * 1024 * 1024
                            } else {
                                0
                            },
                            flow_window_bytes: if loaded_flow_control {
                                32 * 1024 * 1024 / 16
                            } else {
                                0
                            },
                            flow_pending_bytes: 0,
                            flow_fc_bytes: 0,
                            flow_fc_id: None,
                            flow_eos_deadline: None,
                            inactive_since: tokio::time::Instant::now(),
                            rate_tokens: saved.rate_tokens,
                            rate_last_refill: saved
                                .rate_last_refill_unix_ms
                                .map(js_unix_ms_to_instant)
                                .unwrap_or_else(tokio::time::Instant::now),
                            rate_bps: saved.rate_bps,
                            rate_wait_until: saved
                                .rate_wait_until_unix_ms
                                .map(js_unix_ms_to_instant),
                            rate_reserved_kind: saved.rate_reserved_kind,
                            rate_reserved_seq: saved.rate_reserved_seq,
                            rate_reserved_deliveries: saved.rate_reserved_deliveries,
                            rate_reserved_message: saved.rate_reserved_message.map(|message| {
                                let published_at = js_rfc3339_to_instant(&message.time)
                                    .unwrap_or_else(tokio::time::Instant::now);
                                JsMessage {
                                    subject: message.subject,
                                    seq: message.seq,
                                    data: message.data,
                                    headers: message.headers,
                                    time: message.time,
                                    published_at,
                                }
                            }),
                            rate_burst,
                        },
                    )
                })
                .collect();
            self.js_streams.insert(
                name,
                JsStream {
                    subjects: saved.subjects,
                    config: saved.config,
                    created: saved.created,
                    messages,
                    next_seq: saved.next_seq,
                    first_seq: saved.first_seq,
                    last_seq: saved.last_seq,
                    first_ts: saved.first_ts,
                    last_ts: saved.last_ts,
                    mirror_last_active: None,
                    mirror_activity_origin: None,
                    source_seq: HashMap::new(),
                    consumers,
                    dedup,
                    last_msg_id,
                    schedule_next: saved
                        .schedule_next
                        .into_iter()
                        .filter_map(|saved| match saved.next {
                            None => Some((saved.subject, JsScheduleState::Removed)),
                            Some(next) => time::OffsetDateTime::parse(
                                &next,
                                &time::format_description::well_known::Rfc3339,
                            )
                            .ok()
                            .map(|next| (saved.subject, JsScheduleState::Active(next))),
                        })
                        .collect(),
                },
            );
        }
        Ok(())
    }

    /// Retry a failed custom snapshot write on subsequent maintenance ticks.
    fn persist_file_streams(&mut self) -> bool {
        let committed = self.persist_file_streams_inner();
        self.file_persist_pending = !committed;
        if committed {
            self.file_persist_failures = 0;
            self.file_persist_retry_at = None;
        } else {
            self.file_persist_failures = self.file_persist_failures.saturating_add(1);
            let exponent = self.file_persist_failures.saturating_sub(1).min(6);
            let delay = Duration::from_millis(100)
                .saturating_mul(1u32 << exponent)
                .min(Duration::from_secs(5));
            self.file_persist_retry_at = Some(tokio::time::Instant::now() + delay);
        }
        committed
    }

    /// Returns whether the custom snapshot was durably committed. A missing
    /// store path or an untouched memory-only store is a successful no-op.
    fn persist_file_streams_inner(&self) -> bool {
        let Some(path) = self.file_store_path.as_ref() else {
            return true;
        };
        let streams = self
            .js_streams
            .iter()
            .filter(|(_, stream)| {
                stream.config.get("storage").and_then(Value::as_str) == Some("file")
            })
            .map(|(name, stream)| {
                (
                    name.clone(),
                    PersistedFileStream {
                        subjects: stream.subjects.clone(),
                        config: stream.config.clone(),
                        created: stream.created.clone(),
                        messages: stream
                            .messages
                            .values()
                            .map(|message| PersistedFileMessage {
                                subject: message.subject.clone(),
                                seq: message.seq,
                                data: message.data.clone(),
                                headers: message.headers.clone(),
                                time: message.time.clone(),
                            })
                            .collect(),
                        consumers: {
                            let mut consumers: Vec<PersistedFileConsumer> = stream
                                .consumers
                                .values()
                                .map(|consumer| PersistedFileConsumer {
                                    name: consumer.name.clone(),
                                    config: consumer.config.clone(),
                                    created: consumer.created.clone(),
                                    filter_subjects: consumer.filter_subjects.clone(),
                                    next_seq: consumer.next_seq,
                                    skip_list: consumer.skip_list.clone(),
                                    skip_resume: consumer.skip_resume,
                                    delivered_stream_seq: consumer.delivered_stream_seq,
                                    delivered_consumer_seq: consumer.delivered_consumer_seq,
                                    last_active: consumer.last_active.clone(),
                                    ack_floor_stream_seq: consumer.ack_floor_stream_seq,
                                    ack_floor_consumer_seq: consumer.ack_floor_consumer_seq,
                                    ack_last_active: consumer.ack_last_active.clone(),
                                    pending: consumer
                                        .pending
                                        .iter()
                                        .map(|(&stream_seq, pending)| PersistedFilePending {
                                            stream_seq,
                                            consumer_seq: pending.consumer_seq,
                                            first_consumer_seq: pending.first_consumer_seq,
                                            deliveries: pending.deliveries,
                                            delivered_at_unix_ms: js_instant_to_unix_ms(
                                                pending.delivered_at,
                                            ),
                                            redeliver_at_unix_ms: pending
                                                .redeliver_at
                                                .map(js_instant_to_unix_ms),
                                            exhausted: pending.exhausted,
                                            store_pending: pending.store_pending,
                                        })
                                        .collect(),
                                    rate_tokens: consumer.rate_tokens,
                                    rate_last_refill_unix_ms: Some(js_instant_to_unix_ms(
                                        consumer.rate_last_refill,
                                    )),
                                    rate_bps: consumer.rate_bps,
                                    rate_wait_until_unix_ms: consumer
                                        .rate_wait_until
                                        .map(js_instant_to_unix_ms),
                                    rate_reserved_kind: consumer.rate_reserved_kind,
                                    rate_reserved_seq: consumer.rate_reserved_seq,
                                    rate_reserved_deliveries: consumer.rate_reserved_deliveries,
                                    rate_reserved_message: consumer
                                        .rate_reserved_message
                                        .as_ref()
                                        .map(|message| PersistedFileMessage {
                                            subject: message.subject.clone(),
                                            seq: message.seq,
                                            data: message.data.clone(),
                                            headers: message.headers.clone(),
                                            time: message.time.clone(),
                                        }),
                                })
                                .collect();
                            consumers.sort_by(|left, right| left.name.cmp(&right.name));
                            consumers
                        },
                        next_seq: stream.next_seq,
                        first_seq: stream.first_seq,
                        last_seq: stream.last_seq,
                        first_ts: stream.first_ts.clone(),
                        last_ts: stream.last_ts.clone(),
                        last_msg_id: Some(stream.last_msg_id.clone()),
                        schedule_next: {
                            let schedule_subjects: HashSet<&str> = stream
                                .messages
                                .values()
                                .filter(|message| {
                                    js_header_exists(message.headers.as_deref(), "Nats-Schedule")
                                })
                                .map(|message| message.subject.as_str())
                                .collect();
                            let mut schedules: Vec<PersistedFileScheduleState> = stream
                                .schedule_next
                                .iter()
                                .filter(|(subject, _)| schedule_subjects.contains(subject.as_str()))
                                .map(|(subject, state)| PersistedFileScheduleState {
                                    subject: subject.clone(),
                                    next: match state {
                                        JsScheduleState::Active(next) => next
                                            .format(&time::format_description::well_known::Rfc3339)
                                            .ok(),
                                        JsScheduleState::Removed => None,
                                    },
                                })
                                .collect();
                            schedules.sort_by(|left, right| left.subject.cmp(&right.subject));
                            schedules
                        },
                    },
                )
            })
            .collect();
        let snapshot = PersistedFileState {
            version: 1,
            streams,
        };
        // File streams still use this implementation's snapshot format, not
        // nats-server's filestore. Do not create an empty snapshot merely
        // because a Memory-only stream performed an API operation.
        if snapshot.streams.is_empty() && !path.exists() {
            return true;
        }
        let encoded = match serde_json::to_vec(&snapshot) {
            Ok(encoded) => encoded,
            Err(error) => {
                eprintln!("[ERR] cannot encode file stream snapshot: {error}");
                return false;
            }
        };
        if let Some(parent) = path.parent() {
            if let Err(error) = std::fs::create_dir_all(parent) {
                eprintln!(
                    "[ERR] cannot create stream snapshot directory {}: {error}",
                    parent.display()
                );
                return false;
            }
        }
        let temp = path.with_extension("json.tmp");
        let mut file = match std::fs::File::create(&temp) {
            Ok(file) => file,
            Err(error) => {
                eprintln!(
                    "[ERR] cannot create stream snapshot {}: {error}",
                    temp.display()
                );
                return false;
            }
        };
        if let Err(error) = std::io::Write::write_all(&mut file, &encoded) {
            eprintln!(
                "[ERR] cannot write stream snapshot {}: {error}",
                temp.display()
            );
            drop(file);
            let _ = std::fs::remove_file(&temp);
            return false;
        }
        // A successful rename alone does not make the new file contents
        // durable. Flush the temporary file before publishing it with rename.
        if let Err(error) = file.sync_all() {
            eprintln!(
                "[ERR] cannot sync stream snapshot {}: {error}",
                temp.display()
            );
            drop(file);
            let _ = std::fs::remove_file(&temp);
            return false;
        }
        drop(file);
        if let Err(error) = std::fs::rename(&temp, path) {
            eprintln!(
                "[ERR] cannot commit stream snapshot {}: {error}",
                path.display()
            );
            let _ = std::fs::remove_file(&temp);
            return false;
        } else {
            #[cfg(unix)]
            if let Some(parent) = path.parent() {
                match std::fs::File::open(parent) {
                    Ok(directory) => {
                        if let Err(error) = directory.sync_all() {
                            eprintln!(
                                "[ERR] cannot sync stream snapshot directory {}: {error}",
                                parent.display()
                            );
                            return false;
                        }
                    }
                    Err(error) => {
                        eprintln!(
                            "[ERR] cannot open stream snapshot directory {} for sync: {error}",
                            parent.display()
                        );
                        return false;
                    }
                }
            }
        }
        true
    }
}

#[derive(Serialize, Deserialize)]
struct PersistedFileState {
    version: u32,
    streams: HashMap<String, PersistedFileStream>,
}

#[derive(Serialize, Deserialize)]
struct PersistedFileStream {
    subjects: Vec<String>,
    config: Value,
    created: String,
    messages: Vec<PersistedFileMessage>,
    #[serde(default)]
    consumers: Vec<PersistedFileConsumer>,
    next_seq: u64,
    first_seq: u64,
    last_seq: u64,
    first_ts: Option<String>,
    last_ts: Option<String>,
    #[serde(default)]
    last_msg_id: Option<String>,
    #[serde(default)]
    schedule_next: Vec<PersistedFileScheduleState>,
}

#[derive(Serialize, Deserialize)]
struct PersistedFileScheduleState {
    subject: String,
    next: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct PersistedFileConsumer {
    name: String,
    config: Value,
    created: String,
    filter_subjects: Vec<String>,
    next_seq: u64,
    skip_list: Vec<u64>,
    skip_resume: u64,
    delivered_stream_seq: u64,
    delivered_consumer_seq: u64,
    #[serde(default)]
    last_active: Option<String>,
    ack_floor_stream_seq: u64,
    ack_floor_consumer_seq: u64,
    #[serde(default)]
    ack_last_active: Option<String>,
    #[serde(default)]
    pending: Vec<PersistedFilePending>,
    #[serde(default)]
    rate_tokens: Option<f64>,
    #[serde(default)]
    rate_last_refill_unix_ms: Option<u64>,
    #[serde(default)]
    rate_bps: u64,
    #[serde(default)]
    rate_wait_until_unix_ms: Option<u64>,
    #[serde(default)]
    rate_reserved_kind: Option<u8>,
    #[serde(default)]
    rate_reserved_seq: u64,
    #[serde(default)]
    rate_reserved_deliveries: u64,
    #[serde(default)]
    rate_reserved_message: Option<PersistedFileMessage>,
}

#[derive(Serialize, Deserialize)]
struct PersistedFilePending {
    stream_seq: u64,
    consumer_seq: u64,
    first_consumer_seq: u64,
    deliveries: u64,
    delivered_at_unix_ms: u64,
    redeliver_at_unix_ms: Option<u64>,
    exhausted: bool,
    store_pending: bool,
}

#[derive(Serialize, Deserialize)]
struct PersistedFileMessage {
    subject: String,
    seq: u64,
    data: Vec<u8>,
    headers: Option<Vec<u8>>,
    time: String,
}

#[derive(Default)]
struct ServerStats {
    in_msgs: u64,
    in_bytes: u64,
    in_client_msgs: u64,
    in_client_bytes: u64,
    out_msgs: u64,
    out_bytes: u64,
    out_client_msgs: u64,
    out_client_bytes: u64,
}

struct ClientRecord {
    shared: Arc<ClientShared>,
    sids: HashMap<String, u64>,
    sub_order: Vec<u64>,
    /// Client-local L1 match cache (`client.in.results` / `client.in.genid`
    /// in nats-server v2.15.4). A valid hit bypasses `Account.sl.Match`, so it
    /// intentionally does not change the account sublist match/hit counters.
    in_genid: u64,
    in_results: HashSet<String>,
}

#[derive(Clone)]
struct Subscription {
    id: u64,
    client_id: u64,
    sid: String,
    subject: String,
    queue: Option<String>,
    max: u64,
    delivered: u64,
}

#[derive(Clone)]
struct JsMessage {
    subject: String,
    seq: u64,
    data: Vec<u8>,
    headers: Option<Vec<u8>>,
    time: String,
    published_at: tokio::time::Instant,
}

/// A stored message that should be republished to core subscribers and back
/// through normal stream capture, mirroring upstream RePublish.
struct JsRepublish {
    subject: String,
    headers: Vec<u8>,
    payload: Vec<u8>,
}

/// Result of `js_store_message`, including optional republish data computed
/// while the stream state was available.
struct JsStoreOutcome {
    stream: String,
    seq: u64,
    stored_subject: String,
    republish: Option<JsRepublish>,
}

#[derive(Clone, Copy)]
enum JsScheduleState {
    /// Upstream `MsgScheduling.schedules[subj]` is active at this deadline.
    Active(time::OffsetDateTime),
    /// Upstream `removeSubject(subj)` removed the schedule. A later scan must
    /// not reconstruct it from the stored schedule message after the
    /// cancelling message is itself deleted.
    Removed,
}

#[derive(Clone)]
struct JsStream {
    subjects: Vec<String>,
    config: Value,
    created: String,
    messages: BTreeMap<u64, JsMessage>,
    next_seq: u64,
    first_seq: u64,
    last_seq: u64,
    first_ts: Option<String>,
    last_ts: Option<String>,
    /// When the mirror last received a message or completed its consumer
    /// setup. `None` means the mirror has not been observed active yet.
    mirror_last_active: Option<tokio::time::Instant>,
    /// When the mirror's simulated internal consumer was set up. The upstream
    /// mirror consumer has a one-second idle heartbeat which also refreshes
    /// `active`, so the heartbeat phase starts here.
    mirror_activity_origin: Option<tokio::time::Instant>,
    /// Last origin sequence stored through each configured source name. The
    /// memory store exposes this as `sources[].seq` once a message is sourced.
    source_seq: HashMap<String, u64>,
    consumers: HashMap<String, JsConsumer>,
    dedup: HashMap<String, (u64, tokio::time::Instant)>,
    last_msg_id: String,
    /// Per-subject schedule state mirroring upstream `MsgScheduling`: an
    /// active deadline, or an explicit removal. Missing entries are used only
    /// for pre-existing messages after load, where the state was not recorded.
    /// Kept in memory for this subset.
    schedule_next: HashMap<String, JsScheduleState>,
}

#[derive(Clone)]
struct JsConsumer {
    name: String,
    config: Value,
    created: String,
    push_bound: bool,
    filter_subjects: Vec<String>,
    next_seq: u64,
    /// Initial snapshot sequence list for deliver_policy=last_per_subject.
    skip_list: Vec<u64>,
    skip_resume: u64,
    delivered_stream_seq: u64,
    delivered_consumer_seq: u64,
    last_active: Option<String>,
    ack_floor_stream_seq: u64,
    ack_floor_consumer_seq: u64,
    ack_last_active: Option<String>,
    pending: BTreeMap<u64, JsPending>,
    waiting_count: usize,
    pause_woken: bool,
    /// Next push consumer idle heartbeat deadline for `idle_heartbeat`.
    next_push_heartbeat: Option<tokio::time::Instant>,
    /// Flow-control window state for push consumers (`flow_control=true`).
    flow_control: bool,
    flow_limit_bytes: i64,
    flow_window_bytes: i64,
    flow_pending_bytes: i64,
    flow_fc_bytes: i64,
    flow_fc_id: Option<String>,
    /// End-of-burst flow-control deadline for `ack_policy=flow_control`
    /// consumers whose `idle_heartbeat` is longer than `ackFlowControlEOSDelay`.
    flow_eos_deadline: Option<tokio::time::Instant>,
    inactive_since: tokio::time::Instant,
    rate_tokens: Option<f64>,
    rate_last_refill: tokio::time::Instant,
    rate_bps: u64,
    rate_wait_until: Option<tokio::time::Instant>,
    rate_reserved_kind: Option<u8>,
    rate_reserved_seq: u64,
    /// Expected delivery count for a reserved redelivery selected before its
    /// timer wait. Used if an ACK/TERM removes the pending record while the
    /// already-selected redelivery is still waiting on its rate reservation.
    rate_reserved_deliveries: u64,
    /// The message selected before sleeping on its rate reservation. Upstream
    /// keeps this selected pmsg in the delivery goroutine, so a stream delete
    /// during the wait cannot revoke it.
    rate_reserved_message: Option<JsMessage>,
    rate_burst: f64,
}

#[derive(Clone)]
struct JsPending {
    consumer_seq: u64,
    first_consumer_seq: u64,
    deliveries: u64,
    delivered_at: tokio::time::Instant,
    redeliver_at: Option<tokio::time::Instant>,
    exhausted: bool,
    /// The upstream in-memory store keeps its own pending map. A reserved
    /// redelivery whose pending entry was ACKed during the wait is re-created
    /// only in the consumer's pending map (trackPending), not in store state;
    /// a later ACK therefore leaves the stored ack floor unchanged.
    store_pending: bool,
}

type JsDelivery = (String, Option<Vec<u8>>, String, Vec<u8>);

/// One dynamically granted reply subject, mirroring upstream `resp`.
#[derive(Clone)]
struct ReplyPermission {
    created: tokio::time::Instant,
    count: u64,
}

#[derive(Default)]
struct PermissionState {
    permissions: PermissionsConfig,
    replies: HashMap<String, ReplyPermission>,
}

fn is_js_api_request(subject: &str) -> bool {
    if !subject.starts_with("$JS.") {
        return false;
    }
    let mut tokens = subject.split('.');
    let _root = tokens.next();
    let second = tokens.next();
    let third = tokens.next();
    second == Some("API") || third == Some("API")
}

struct ClientShared {
    id: u64,
    peer: SocketAddr,
    tx: mpsc::UnboundedSender<Bytes>,
    pending_bytes: Arc<AtomicU64>,
    max_pending: i64,
    session_close: watch::Sender<bool>,
    slow_consumer: AtomicBool,
    slow_write_deadline: AtomicBool,
    /// Upstream `isSlowConsumer`: set by a retrying write timeout that made
    /// progress and cleared after the following successful flush. It changes
    /// the notice from "Detected" to "State" and triggers the recovery notice.
    slow_consumer_retrying: AtomicBool,
    slow_consumers: Arc<AtomicU64>,
    slow_consumer_clients: Arc<AtomicU64>,
    stalled_clients: Arc<AtomicU64>,
    stalls: AtomicU64,
    stall_gate: Mutex<Option<Arc<StallGate>>>,
    verbose: AtomicBool,
    pedantic: AtomicBool,
    echo: AtomicBool,
    headers: AtomicBool,
    no_responders: AtomicBool,
    protocol: AtomicI64,
    connect_received: AtomicBool,
    first_pong_sent: AtomicBool,
    ping_out: AtomicUsize,
    rtt_known: AtomicBool,
    rtt_nanos: AtomicU64,
    rtt_start: Mutex<Option<tokio::time::Instant>>,
    /// Set by the keepalive task immediately before it asks the session to
    /// close, so `/connz?state=closed` can report `Stale Connection`.
    stale_connection: AtomicBool,
    start_wall: SystemTime,
    start_instant: tokio::time::Instant,
    last_in: Mutex<tokio::time::Instant>,
    in_msgs: AtomicU64,
    in_bytes: AtomicU64,
    out_msgs: AtomicU64,
    out_bytes: AtomicU64,
    meta: Mutex<ClientMeta>,
    credentials: Mutex<ClientCredentials>,
    /// Per-connection INFO challenge used by NKey CONNECT signatures.
    nonce: Option<String>,
    /// `/connz` reports `type: "websocket"` for clients accepted by the
    /// WebSocket listener, matching upstream `clientTypeString`.
    is_websocket: bool,
    /// Verified TLS connection metadata and peer certificate DER chain.
    tls_info: Mutex<Option<TlsConnInfo>>,
    permissions: Mutex<PermissionState>,
    authorized_user: Mutex<Option<String>>,
}

impl ClientShared {
    #[allow(clippy::too_many_arguments)]
    fn new(
        id: u64,
        peer: SocketAddr,
        tx: mpsc::UnboundedSender<Bytes>,
        nonce: Option<String>,
        is_websocket: bool,
        max_pending: i64,
        slow_consumers: Arc<AtomicU64>,
        slow_consumer_clients: Arc<AtomicU64>,
        stalled_clients: Arc<AtomicU64>,
    ) -> Self {
        // `defaultOpts` in nats-server v2.15.4 is
        // ClientOpts{Verbose:true, Pedantic:true, Echo:true}.
        let (session_close, _) = watch::channel(false);
        Self {
            id,
            peer,
            tx,
            pending_bytes: Arc::new(AtomicU64::new(0)),
            max_pending,
            session_close,
            slow_consumer: AtomicBool::new(false),
            slow_write_deadline: AtomicBool::new(false),
            slow_consumer_retrying: AtomicBool::new(false),
            slow_consumers,
            slow_consumer_clients,
            stalled_clients,
            stalls: AtomicU64::new(0),
            stall_gate: Mutex::new(None),
            verbose: AtomicBool::new(true),
            pedantic: AtomicBool::new(true),
            echo: AtomicBool::new(true),
            headers: AtomicBool::new(false),
            no_responders: AtomicBool::new(false),
            protocol: AtomicI64::new(0),
            connect_received: AtomicBool::new(false),
            first_pong_sent: AtomicBool::new(false),
            ping_out: AtomicUsize::new(0),
            rtt_known: AtomicBool::new(false),
            rtt_nanos: AtomicU64::new(0),
            rtt_start: Mutex::new(None),
            stale_connection: AtomicBool::new(false),
            start_wall: SystemTime::now(),
            start_instant: tokio::time::Instant::now(),
            last_in: Mutex::new(tokio::time::Instant::now()),
            in_msgs: AtomicU64::new(0),
            in_bytes: AtomicU64::new(0),
            out_msgs: AtomicU64::new(0),
            out_bytes: AtomicU64::new(0),
            meta: Mutex::new(ClientMeta::default()),
            credentials: Mutex::new(ClientCredentials::default()),
            nonce,
            is_websocket,
            tls_info: Mutex::new(None),
            permissions: Mutex::new(PermissionState::default()),
            authorized_user: Mutex::new(None),
        }
    }

    fn send(&self, data: Bytes) -> bool {
        if self.slow_consumer.load(Ordering::Relaxed)
            || self.slow_write_deadline.load(Ordering::Relaxed)
        {
            return false;
        }
        let size = data.len() as u64;
        let pending = self.pending_bytes.fetch_add(size, Ordering::Relaxed) + size;
        if self.max_pending <= 0 || pending > self.max_pending as u64 {
            // Upstream subtracts the rejected chunk before closing, so pending
            // bytes do not include the message that tripped MaxPending.
            self.pending_bytes.fetch_sub(size, Ordering::Relaxed);
            self.mark_slow_consumer();
            return false;
        }
        if self.tx.send(data).is_err() {
            self.pending_bytes.fetch_sub(size, Ordering::Relaxed);
            return false;
        }
        self.maybe_open_stall_gate(pending);
        true
    }

    fn stall_threshold(&self) -> Option<u64> {
        (self.max_pending > 0).then(|| (self.max_pending as u64 / 4) * 3)
    }

    fn maybe_open_stall_gate(&self, pending: u64) {
        let Some(threshold) = self.stall_threshold() else {
            return;
        };
        if pending <= threshold {
            return;
        }
        let mut gate = self
            .stall_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if gate.is_none() {
            let (closed, _) = watch::channel(false);
            *gate = Some(Arc::new(StallGate { closed }));
        }
    }

    fn maybe_close_stall_gate(&self, pending: u64) {
        let Some(threshold) = self.stall_threshold() else {
            return;
        };
        if pending < threshold {
            self.close_stall_gate();
        }
    }

    fn close_stall_gate(&self) {
        let gate = self
            .stall_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(gate) = gate {
            gate.closed.send_replace(true);
        }
    }

    fn stall_snapshot(&self) -> Option<(Arc<StallGate>, u64)> {
        if self.slow_consumer.load(Ordering::Relaxed)
            || self.slow_write_deadline.load(Ordering::Relaxed)
        {
            return None;
        }
        let gate = self
            .stall_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()?;
        Some((gate, self.pending_bytes.load(Ordering::Relaxed)))
    }

    fn mark_slow_consumer(&self) {
        if !self.slow_consumer.swap(true, Ordering::AcqRel) {
            self.slow_consumers.fetch_add(1, Ordering::Relaxed);
            self.slow_consumer_clients.fetch_add(1, Ordering::Relaxed);
            let notice = slow_consumer_max_pending_notice(self.max_pending);
            eprintln!("[INF] {notice}");
            self.close_stall_gate();
            let _ = self.session_close.send(true);
        }
    }

    fn mark_slow_write_deadline(
        &self,
        already_slow: bool,
        write_deadline: Duration,
        chunks: usize,
        attempted: usize,
    ) {
        // Preserve an earlier Pending Bytes close reason. Upstream closes the
        // connection once from the first slow-consumer path that fires.
        if self.slow_consumer.load(Ordering::Acquire)
            && !self.slow_write_deadline.load(Ordering::Acquire)
        {
            return;
        }
        if self.slow_write_deadline.swap(true, Ordering::AcqRel) {
            return;
        }
        // Upstream `handleWriteTimeout` records the reason but does not
        // increment the slow-consumer counter before CONNECT is received.
        let connect_received = self.connect_received.load(Ordering::Acquire);
        if connect_received && !self.slow_consumer.swap(true, Ordering::AcqRel) {
            self.slow_consumers.fetch_add(1, Ordering::Relaxed);
            self.slow_consumer_clients.fetch_add(1, Ordering::Relaxed);
        }
        if connect_received {
            let notice =
                slow_consumer_timeout_notice(already_slow, write_deadline, chunks, attempted);
            eprintln!("[INF] {notice}");
        }
        self.close_stall_gate();
        let _ = self.session_close.send(true);
    }

    /// Returns true when the retry policy keeps the client open.
    fn handle_write_timeout(
        &self,
        policy: WriteTimeoutPolicy,
        wrote_any: bool,
        write_deadline: Duration,
        chunks: usize,
        attempted: usize,
    ) -> bool {
        if self.slow_consumer.load(Ordering::Relaxed)
            || self.slow_write_deadline.load(Ordering::Relaxed)
        {
            return false;
        }
        // Upstream resolves CLIENT's default policy to close before this path,
        // and only retries when this flush wrote at least one byte.
        if policy == WriteTimeoutPolicy::Retry
            && self.connect_received.load(Ordering::Acquire)
            && wrote_any
        {
            // For CLIENT connections upstream increments slowConsumers on
            // every write timeout, including timeouts while already marked.
            let already_slow = self.slow_consumer_retrying.swap(true, Ordering::AcqRel);
            self.slow_consumers.fetch_add(1, Ordering::Relaxed);
            self.slow_consumer_clients.fetch_add(1, Ordering::Relaxed);
            let notice =
                slow_consumer_timeout_notice(already_slow, write_deadline, chunks, attempted);
            eprintln!("[INF] {notice}");
            return true;
        }
        let already_slow = self.slow_consumer_retrying.load(Ordering::Acquire);
        self.mark_slow_write_deadline(already_slow, write_deadline, chunks, attempted);
        false
    }

    fn slow_consumer_close_reason(&self) -> Option<ClosedReason> {
        if self.slow_write_deadline.load(Ordering::Relaxed) {
            Some(ClosedReason::SlowConsumerWriteDeadline)
        } else if self.slow_consumer.load(Ordering::Relaxed) {
            Some(ClosedReason::SlowConsumerPendingBytes)
        } else {
            None
        }
    }

    fn mark_connect_rtt(&self) {
        let nanos = self.start_instant.elapsed().as_nanos();
        self.rtt_nanos
            .store(nanos.min(u128::from(u64::MAX)) as u64, Ordering::Relaxed);
    }

    fn mark_rtt_ping(&self) {
        *self
            .rtt_start
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(tokio::time::Instant::now());
    }

    fn record_rtt_pong(&self) {
        let start = *self
            .rtt_start
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(start) = start {
            let nanos = start.elapsed().as_nanos();
            self.rtt_nanos
                .store(nanos.min(u128::from(u64::MAX)) as u64, Ordering::Relaxed);
        }
    }

    fn touch_activity(&self) {
        let mut last_in = self
            .last_in
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *last_in = tokio::time::Instant::now();
    }

    fn set_permissions(&self, permissions: PermissionsConfig) {
        let mut state = self
            .permissions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.permissions = permissions;
        state.replies.clear();
    }

    fn set_authorized_user(&self, user: Option<String>) {
        *self
            .authorized_user
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = user;
    }

    fn authorized_user(&self) -> Option<String> {
        self.authorized_user
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Upstream `getRawAuthUser`: `/connz?auth=1` uses the CONNECT credentials
    /// even when authentication failed. Token credentials remain redacted.
    fn raw_auth_user(&self) -> Option<String> {
        {
            let credentials = self
                .credentials
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(nkey) = credentials
                .nkey
                .as_deref()
                .filter(|value| !value.is_empty())
            {
                return Some(nkey.to_owned());
            }
            if let Some(username) = credentials
                .username
                .as_deref()
                .filter(|value| !value.is_empty())
            {
                return Some(username.to_owned());
            }
            if credentials
                .jwt
                .as_deref()
                .is_some_and(|value| !value.is_empty())
            {
                // Upstream uses the decoded JWT public key here; JWT/operator
                // authentication is outside this subset.
                return None;
            }
            if credentials
                .token
                .as_deref()
                .is_some_and(|value| !value.is_empty())
            {
                return Some("[REDACTED]".to_owned());
            }
        }
        // no_auth_user and TLS map may assign an identity without CONNECT
        // credentials; upstream reflects that assigned username as well.
        self.authorized_user()
    }

    fn set_tls_info(&self, info: TlsConnInfo) {
        *self
            .tls_info
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(info);
    }

    fn tls_info(&self) -> Option<TlsConnInfo> {
        self.tls_info
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn peer_certificate(&self) -> Option<Vec<u8>> {
        self.tls_info()
            .and_then(|info| info.peer_certificates.into_iter().next())
    }

    fn permissions_snapshot(&self) -> PermissionsConfig {
        self.permissions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .permissions
            .clone()
    }

    /// Upstream `pubAllowedWithResp`: ordinary publish permissions first, then
    /// a tracked dynamic reply subject with max-message/TTL enforcement.
    fn allows_publish_or_response(&self, subject: &str) -> bool {
        let mut state = self
            .permissions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.permissions.allows_publish(subject) {
            return true;
        }
        let Some(response) = state.permissions.allow_responses.clone() else {
            return false;
        };
        let Some(entry) = state.replies.get_mut(subject) else {
            return false;
        };
        entry.count = entry.count.saturating_add(1);
        let max_exceeded = response.max_msgs > 0 && entry.count as i64 > response.max_msgs;
        let expired =
            response.expires > Duration::ZERO && entry.created.elapsed() > response.expires;
        if max_exceeded || expired {
            state.replies.remove(subject);
            return false;
        }
        true
    }

    /// Upstream `deliverMsg`: remember a reply subject for a client that has
    /// allow_responses, unless ordinary publish permissions already allow it
    /// or the reply is a JetStream API subject.
    fn track_response_permission(&self, reply: &str) {
        if reply.is_empty() || is_js_api_request(reply) {
            return;
        }
        let mut state = self
            .permissions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.permissions.allow_responses.is_none() {
            return;
        }
        if state.permissions.allows_publish(reply) {
            return;
        }
        state.replies.insert(
            reply.to_owned(),
            ReplyPermission {
                created: tokio::time::Instant::now(),
                count: 0,
            },
        );
    }
}

#[derive(Clone, Default)]
struct ClientMeta {
    name: Option<String>,
    lang: Option<String>,
    version: Option<String>,
}

#[derive(Clone, Default)]
struct ClientCredentials {
    username: Option<String>,
    password: Option<String>,
    token: Option<String>,
    nkey: Option<String>,
    signature: Option<String>,
    jwt: Option<String>,
}

#[derive(Clone)]
struct ClientOptions {
    verbose: bool,
    pedantic: bool,
    echo: bool,
    headers: bool,
    no_responders: bool,
    protocol: i64,
    username: Option<String>,
    password: Option<String>,
    token: Option<String>,
    nkey: Option<String>,
    signature: Option<String>,
    jwt: Option<String>,
    name: Option<String>,
    lang: Option<String>,
    version: Option<String>,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            verbose: true,
            pedantic: true,
            echo: true,
            headers: false,
            no_responders: false,
            protocol: 0,
            username: None,
            password: None,
            token: None,
            nkey: None,
            signature: None,
            jwt: None,
            name: None,
            lang: None,
            version: None,
        }
    }
}

fn load_options(client: &ClientShared) -> ClientOptions {
    let credentials = client
        .credentials
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    let meta = client
        .meta
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    ClientOptions {
        verbose: client.verbose.load(Ordering::Relaxed),
        pedantic: client.pedantic.load(Ordering::Relaxed),
        echo: client.echo.load(Ordering::Relaxed),
        headers: client.headers.load(Ordering::Relaxed),
        no_responders: client.no_responders.load(Ordering::Relaxed),
        protocol: client.protocol.load(Ordering::Relaxed),
        username: credentials.username,
        password: credentials.password,
        token: credentials.token,
        nkey: credentials.nkey,
        signature: credentials.signature,
        jwt: credentials.jwt,
        name: meta.name,
        lang: meta.lang,
        version: meta.version,
    }
}

fn store_options(client: &ClientShared, options: &ClientOptions) {
    client.verbose.store(options.verbose, Ordering::Relaxed);
    client.pedantic.store(options.pedantic, Ordering::Relaxed);
    client.echo.store(options.echo, Ordering::Relaxed);
    client.headers.store(options.headers, Ordering::Relaxed);
    client
        .no_responders
        .store(options.no_responders, Ordering::Relaxed);
    client.protocol.store(options.protocol, Ordering::Relaxed);
    let mut credentials = client
        .credentials
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    credentials.username = options.username.clone();
    credentials.password = options.password.clone();
    credentials.token = options.token.clone();
    credentials.nkey = options.nkey.clone();
    credentials.signature = options.signature.clone();
    credentials.jwt = options.jwt.clone();
    *client
        .meta
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = ClientMeta {
        name: options.name.clone(),
        lang: options.lang.clone(),
        version: options.version.clone(),
    };
}

fn json_bool(map: &serde_json::Map<String, Value>, key: &str, out: &mut bool) -> Result<(), ()> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(()),
        Some(Value::Bool(value)) => {
            *out = *value;
            Ok(())
        }
        Some(_) => Err(()),
    }
}

fn validate_string_field(map: &serde_json::Map<String, Value>, key: &str) -> Result<(), ()> {
    match map.get(key) {
        None | Some(Value::Null) | Some(Value::String(_)) => Ok(()),
        Some(_) => Err(()),
    }
}

fn json_string(
    map: &serde_json::Map<String, Value>,
    key: &str,
    out: &mut Option<String>,
) -> Result<(), ()> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(()),
        Some(Value::String(value)) => {
            *out = Some(value.clone());
            Ok(())
        }
        Some(_) => Err(()),
    }
}

/// Reproduces `json.Unmarshal(arg, &c.opts)` against the options already
/// present on the client: missing and null fields retain their prior value.
fn parse_connect_options(raw: &str, mut options: ClientOptions) -> Result<ClientOptions, ()> {
    let value: Value = serde_json::from_str(raw).map_err(|_| ())?;
    let Value::Object(map) = value else {
        return if value.is_null() {
            Ok(options)
        } else {
            Err(())
        };
    };

    json_bool(&map, "verbose", &mut options.verbose)?;
    json_bool(&map, "pedantic", &mut options.pedantic)?;
    json_bool(&map, "echo", &mut options.echo)?;
    json_bool(&map, "headers", &mut options.headers)?;
    json_bool(&map, "no_responders", &mut options.no_responders)?;
    json_string(&map, "user", &mut options.username)?;
    json_string(&map, "pass", &mut options.password)?;
    json_string(&map, "auth_token", &mut options.token)?;

    // Other ClientOpts scalar fields do affect whether Go's JSON decoder
    // rejects the CONNECT, even though v0.1 has no auth/TLS subsystem yet.
    for key in ["tls_required", "new_account"] {
        let mut ignored = false;
        json_bool(&map, key, &mut ignored)?;
    }
    json_string(&map, "nkey", &mut options.nkey)?;
    json_string(&map, "sig", &mut options.signature)?;
    json_string(&map, "jwt", &mut options.jwt)?;
    for key in ["account", "remote_account", "proxy_sig"] {
        validate_string_field(&map, key)?;
    }
    json_string(&map, "name", &mut options.name)?;
    json_string(&map, "lang", &mut options.lang)?;
    json_string(&map, "version", &mut options.version)?;
    for key in ["import", "export"] {
        match map.get(key) {
            None | Some(Value::Null) | Some(Value::Object(_)) => {}
            Some(_) => return Err(()),
        }
    }
    if let Some(value) = map.get("protocol") {
        match value {
            Value::Null => {}
            Value::Number(number) => {
                options.protocol = number.as_i64().ok_or(())?;
            }
            _ => return Err(()),
        }
    }
    Ok(options)
}

async fn accept_loop(
    listener: TcpListener,
    shared: Arc<ServerShared>,
    shutdown: watch::Receiver<bool>,
) {
    let mut tasks = JoinSet::new();
    loop {
        let mut wait_for_shutdown = shutdown.clone();
        tokio::select! {
            _ = wait_for_shutdown.wait_for(|value| *value) => break,
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, peer)) => {
                        let _ = stream.set_nodelay(true);
                        let server = shared.clone();
                        let rx = shutdown.clone();
                        tasks.spawn(client_task(stream, peer, server, rx));
                    }
                    Err(error) => {
                        eprintln!("[ERR] accept error: {error}");
                        break;
                    }
                }
            }
        }
    }
    while tasks.join_next().await.is_some() {}
}

async fn websocket_accept_loop(
    listener: TcpListener,
    shared: Arc<ServerShared>,
    shutdown: watch::Receiver<bool>,
) {
    let mut tasks = JoinSet::new();
    loop {
        let mut wait_for_shutdown = shutdown.clone();
        tokio::select! {
            _ = wait_for_shutdown.wait_for(|value| *value) => break,
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, peer)) => {
                        let _ = stream.set_nodelay(true);
                        let server = shared.clone();
                        let rx = shutdown.clone();
                        tasks.spawn(websocket_client_task(stream, peer, server, rx));
                    }
                    Err(error) => {
                        eprintln!("[ERR] websocket accept error: {error}");
                        break;
                    }
                }
            }
        }
    }
    while tasks.join_next().await.is_some() {}
}

fn register_client(
    shared: &ServerShared,
    peer: SocketAddr,
    tx: mpsc::UnboundedSender<Bytes>,
    is_websocket: bool,
) -> (u64, Arc<ClientShared>, bool) {
    let mut state = lock_state(&shared.state);
    let cid = state.next_cid;
    state.next_cid = state.next_cid.wrapping_add(1);
    state.total_connections = state.total_connections.saturating_add(1);
    let nonce = shared.config.requires_nonce().then(nkey::generate_nonce);
    let client = Arc::new(ClientShared::new(
        cid,
        peer,
        tx,
        nonce,
        is_websocket,
        shared.config.max_pending,
        shared.slow_consumers.clone(),
        shared.slow_consumer_clients.clone(),
        shared.stalled_clients.clone(),
    ));
    let limit = shared.config.max_connections;
    let rejected = limit < 0 || (limit > 0 && state.clients.len() as i64 >= limit);
    if !rejected {
        state.clients.insert(
            cid,
            ClientRecord {
                shared: client.clone(),
                sids: HashMap::new(),
                sub_order: Vec::new(),
                in_genid: 0,
                in_results: HashSet::new(),
            },
        );
    }
    (cid, client, rejected)
}

async fn websocket_client_task(
    stream: TcpStream,
    peer: SocketAddr,
    shared: Arc<ServerShared>,
    shutdown: watch::Receiver<bool>,
) {
    let peer_ip = peer.ip().to_string();
    let Some(websocket) = shared.config.websocket.clone() else {
        return;
    };
    let mut tls_info: Option<TlsConnInfo> = None;
    let (read_half, write_half): (BoxedRead, BoxedWrite) =
        if let Some(tls) = shared.websocket_tls.as_ref() {
            let accepted = tokio::time::timeout(tls.timeout, tls.acceptor.accept(stream)).await;
            let Ok(Ok(tls_stream)) = accepted else {
                return;
            };
            tls_info = capture_tls_info(&tls_stream);
            let (read, write) = tokio::io::split(tls_stream);
            (Box::new(read), Box::new(write))
        } else {
            let (read, write) = tokio::io::split(stream);
            (Box::new(read), Box::new(write))
        };
    let options = match websocket::upgrade_options(
        &websocket,
        shared.websocket_tls.is_some(),
        shared.config.max_payload,
    ) {
        Ok(options) => options,
        Err(message) => {
            eprintln!("[ERR] websocket options error: {message}");
            return;
        }
    };
    let upgraded = match websocket::upgrade(read_half, write_half, options).await {
        Ok(upgraded) => upgraded,
        Err(error) => {
            eprintln!("[ERR] websocket handshake error: {error}");
            return;
        }
    };
    let (tx, rx) = mpsc::unbounded_channel::<Bytes>();
    let (cid, client, rejected) = register_client(&shared, peer, tx.clone(), true);
    if let Some(info) = tls_info {
        client.set_tls_info(info);
    }
    let Some(websocket_addr) = shared.websocket_addr else {
        return;
    };
    let info = shared.info_bytes_at(
        cid,
        &peer_ip,
        false,
        &websocket.host.to_string(),
        websocket_addr.port(),
        client.nonce.as_deref(),
        true,
        false,
    );
    let cookies = upgraded.cookies;
    let io = upgraded.io;
    if rejected {
        let (_, mut write_half) = tokio::io::split(io);
        let _ = write_half.write_all(&info).await;
        let _ = write_half
            .write_all(b"-ERR 'maximum connections exceeded'\r\n")
            .await;
        let _ = write_half.shutdown().await;
        finalize_closed_client(&shared, &client, ClosedReason::MaxConnectionsExceeded);
        drop(tx);
        drop(client);
        return;
    }
    let (read_half, write_half) = tokio::io::split(io);
    drop(tx);
    run_client_session(
        Box::new(read_half),
        Box::new(write_half),
        cid,
        client,
        peer_ip,
        shared,
        shutdown,
        rx,
        Some(info),
        Some(cookies),
    )
    .await;
}

async fn write_loop<W: AsyncWrite + Send + Unpin + 'static>(
    pending_bytes: Arc<AtomicU64>,
    client: Weak<ClientShared>,
    write_deadline: Duration,
    write_timeout: WriteTimeoutPolicy,
    mut writer: W,
    mut rx: mpsc::UnboundedReceiver<Bytes>,
) {
    // Upstream `flushOutbound` writes at most `nbMaxVectorSize` queued buffers
    // per batch and applies the write deadline to that batch. Keep the same
    // unit here so retry decisions and pending-byte accounting are batch-based.
    const MAX_BATCH_MESSAGES: usize = 1024;
    while let Some(first) = rx.recv().await {
        let flush_start = tokio::time::Instant::now();
        let mut batch = vec![first];
        while batch.len() < MAX_BATCH_MESSAGES {
            match rx.try_recv() {
                Ok(data) => batch.push(data),
                Err(_) => break,
            }
        }
        let batch_total = batch.iter().map(Bytes::len).sum::<usize>();
        let mut message_index = 0usize;
        let mut message_offset = 0usize;
        let mut batch_offset = 0usize;
        let mut accounted = 0u64;
        let mut closed = false;
        while message_index < batch.len() {
            let attempt_start = batch_offset;
            let result = tokio::time::timeout(write_deadline, async {
                while message_index < batch.len() {
                    let data = &batch[message_index];
                    match writer.write(&data[message_offset..]).await {
                        Ok(0) => return Err(()),
                        Ok(written) => {
                            message_offset += written;
                            batch_offset += written;
                            if message_offset == data.len() {
                                message_index += 1;
                                message_offset = 0;
                            }
                        }
                        Err(_) => return Err(()),
                    }
                }
                Ok(())
            })
            .await;
            match result {
                Ok(Ok(())) => {}
                Ok(Err(())) => {
                    closed = true;
                    break;
                }
                Err(_) => {
                    let wrote_any = batch_offset > attempt_start;
                    let Some(client) = client.upgrade() else {
                        closed = true;
                        break;
                    };
                    if !client.handle_write_timeout(
                        write_timeout,
                        wrote_any,
                        write_deadline,
                        batch.len(),
                        batch_total,
                    ) {
                        closed = true;
                        break;
                    }
                    // Retry keeps the connection open. Upstream subtracts the
                    // bytes written by the non-closing flush from out.pb.
                    let progress = (batch_offset - attempt_start) as u64;
                    let deduct = progress.min(batch_total as u64 - accounted);
                    if deduct > 0 {
                        let previous = pending_bytes.fetch_sub(deduct, Ordering::Relaxed);
                        client.maybe_close_stall_gate(previous - deduct);
                        accounted += deduct;
                    }
                }
            }
        }
        if closed {
            break;
        }
        if batch_offset == batch_total && accounted < batch_total as u64 {
            let deduct = batch_total as u64 - accounted;
            let previous = pending_bytes.fetch_sub(deduct, Ordering::Relaxed);
            if let Some(client) = client.upgrade() {
                client.maybe_close_stall_gate(previous - deduct);
            }
        }
        if let Some(client) = client.upgrade()
            && client.slow_consumer_retrying.swap(false, Ordering::AcqRel)
        {
            let notice =
                slow_consumer_recovered_notice(flush_start.elapsed(), batch.len(), batch_total);
            eprintln!("[INF] {notice}");
        }
    }
    if let Some(client) = client.upgrade() {
        client.close_stall_gate();
    }
    let _ = writer.shutdown().await;
}

async fn stall_fast_producer(targets: Vec<StallWait>, elapsed: &mut Duration) {
    const STALL_MIN_DURATION: Duration = Duration::from_millis(2);
    const STALL_MAX_DURATION: Duration = Duration::from_millis(5);
    const STALL_TOTAL_ALLOWED: Duration = Duration::from_millis(10);
    for wait in targets {
        if *elapsed > STALL_TOTAL_ALLOWED {
            break;
        }
        let mut ttl = if wait.pending >= wait.max_pending {
            STALL_MAX_DURATION
        } else {
            STALL_MIN_DURATION
        };
        if *elapsed + ttl > STALL_TOTAL_ALLOWED {
            ttl = STALL_TOTAL_ALLOWED.saturating_sub(*elapsed);
        }
        // Upstream attributes each stall to the slow consumer, not the
        // producer that was made to wait.
        wait.target.stalls.fetch_add(1, Ordering::Relaxed);
        wait.target.stalled_clients.fetch_add(1, Ordering::Relaxed);
        let mut closed = wait.gate.closed.subscribe();
        let start = tokio::time::Instant::now();
        let _ = tokio::time::timeout(ttl, closed.wait_for(|value| *value)).await;
        *elapsed += start.elapsed();
    }
}

fn client_subscription_snapshots(state: &State, client_id: u64) -> Vec<ClientSubscriptionSnapshot> {
    let Some(record) = state.clients.get(&client_id) else {
        return Vec::new();
    };
    record
        .sub_order
        .iter()
        .filter_map(|sub_id| state.subs.get(sub_id))
        .map(|subscription| ClientSubscriptionSnapshot {
            subject: subscription.subject.clone(),
            queue: subscription.queue.clone(),
            sid: subscription.sid.clone(),
            delivered: subscription.delivered,
            max: subscription.max,
        })
        .collect()
}

fn push_closed_client(state: &mut State, record: ClosedClientRecord, max: usize) {
    if max == 0 {
        return;
    }
    while state.closed_clients.len() >= max {
        state.closed_clients.pop_front();
    }
    state.closed_clients.push_back(record);
}

/// Save the closed-client snapshot, then remove the client's subscriptions and
/// live record. This mirrors upstream `saveClosedClient`/`clearConnection` for
/// the lifecycle paths represented by this subset.
fn finalize_closed_client(shared: &ServerShared, client: &ClientShared, reason: ClosedReason) {
    if reason == ClosedReason::StaleConnection {
        shared.stale_connections.fetch_add(1, Ordering::Relaxed);
        shared
            .stale_connection_clients
            .fetch_add(1, Ordering::Relaxed);
    }
    let mut state = lock_state(&shared.state);
    let subscriptions = client_subscription_snapshots(&state, client.id);
    let record = ClosedClientRecord::from_client(client, subscriptions, reason, SystemTime::now());
    state.clear_client_subs(client.id);
    state.clients.remove(&client.id);
    push_closed_client(&mut state, record, shared.config.max_closed_clients);
}

/// Server-initiated liveness probe. Mirrors the client path of
/// `processPingTimer` in nats-server v2.15.4: the first timer is capped at
/// two seconds and randomized by up to 20%, later timers use PingInterval;
/// active input can defer a ping, PONG clears outstanding pings and the
/// (maxPingsOut + 1)-th due ping emits `Stale Connection` and closes.
async fn keepalive_task(
    client: Arc<ClientShared>,
    ping_interval: Duration,
    max_pings_out: usize,
    close_tx: watch::Sender<bool>,
    mut session_close_rx: watch::Receiver<bool>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut first = true;
    loop {
        let base = if first {
            ping_interval.min(FIRST_CLIENT_PING_INTERVAL)
        } else {
            ping_interval
        };
        let delay = if first {
            let span = (base / 5).as_nanos() as u64;
            if span > 0 {
                base + Duration::from_nanos(fastrand::u64(0..span))
            } else {
                base
            }
        } else {
            base
        };
        tokio::select! {
            _ = shutdown.wait_for(|value| *value) => break,
            _ = session_close_rx.wait_for(|value| *value) => break,
            _ = tokio::time::sleep(delay) => {
                first = false;
                let now = tokio::time::Instant::now();
                let last_in = *client
                    .last_in
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let need_rtt = !client.rtt_known.load(Ordering::Relaxed);
                if now.saturating_duration_since(last_in) < ping_interval && !need_rtt {
                    continue;
                }
                let outstanding = client.ping_out.load(Ordering::Relaxed);
                if outstanding + 1 > max_pings_out {
                    send_error(&client, "Stale Connection");
                    client.stale_connection.store(true, Ordering::Relaxed);
                    let _ = close_tx.send(true);
                    break;
                }
                client.mark_rtt_ping();
                client.ping_out.store(outstanding + 1, Ordering::Relaxed);
                let _ = client.send(Bytes::from_static(PING));
            }
        }
    }
}

async fn accept_client_tls(
    tls: &BuiltTls,
    stream: TcpStream,
) -> Option<tokio_rustls::server::TlsStream<TcpStream>> {
    match tokio::time::timeout(tls.timeout, tls.acceptor.accept(stream)).await {
        Ok(Ok(stream)) => Some(stream),
        _ => None,
    }
}

fn capture_tls_info(stream: &tokio_rustls::server::TlsStream<TcpStream>) -> Option<TlsConnInfo> {
    let connection = stream.get_ref().1;
    let protocol = connection.protocol_version()?;
    let version = match protocol {
        rustls::ProtocolVersion::TLSv1_2 => "1.2".to_owned(),
        rustls::ProtocolVersion::TLSv1_3 => "1.3".to_owned(),
        _ => format!("Unknown [0x{:x}]", u16::from(protocol)),
    };
    let suite = connection.negotiated_cipher_suite()?.suite();
    let cipher = go_cipher_suite_name(suite)
        .map(str::to_owned)
        .unwrap_or_else(|| format!("0x{:04X}", u16::from(suite)));
    let peer_certificates = connection
        .peer_certificates()
        .map(|certificates| {
            certificates
                .iter()
                .map(|certificate| certificate.as_ref().to_vec())
                .collect()
        })
        .unwrap_or_default();
    Some(TlsConnInfo {
        version,
        cipher,
        peer_certificates,
        tls_first: false,
    })
}

async fn client_task(
    mut stream: TcpStream,
    peer: SocketAddr,
    shared: Arc<ServerShared>,
    shutdown: watch::Receiver<bool>,
) {
    let peer_ip = peer.ip().to_string();
    let (tx, rx) = mpsc::unbounded_channel::<Bytes>();

    let (cid, client, rejected) = register_client(&shared, peer, tx.clone(), false);
    let mut info = shared.info_bytes(
        cid,
        &peer_ip,
        false,
        client.nonce.as_deref(),
        false,
        shared.tls.as_ref().is_some_and(|tls| tls.handshake_first),
    );
    if rejected {
        // Upstream sends the initial INFO before checking MaxConn, then emits
        // `-ERR 'maximum connections exceeded'` and closes without adding the
        // client to the connection map.
        let handshake_first = shared.tls.as_ref().is_some_and(|tls| tls.handshake_first);
        if !handshake_first {
            let _ = stream.write_all(&info).await;
        }
        let error = "-ERR 'maximum connections exceeded'\r\n";
        let _ = stream.write_all(error.as_bytes()).await;
        let _ = stream.shutdown().await;
        finalize_closed_client(&shared, &client, ClosedReason::MaxConnectionsExceeded);
        drop(tx);
        drop(client);
        return;
    }

    // Transport setup: plaintext clients and TLS-handshake-first clients get
    // INFO through the outbound queue; normal TLS sends INFO in cleartext
    // first and then upgrades the same TcpStream. With an upstream
    // `handshake_first` fallback delay, wait for the client to start the TLS
    // handshake and only send INFO first when nothing arrives in time.
    let mut tls_info: Option<TlsConnInfo> = None;
    let mut used_tls = false;
    let mut send_info_before_tls = shared.tls.is_none();
    if let Some(tls) = shared.tls.as_ref() {
        if tls.handshake_first {
            if !tls.handshake_first_fallback.is_zero() {
                let mut first_byte = [0u8; 1];
                let client_started_tls = matches!(
                    tokio::time::timeout(
                        tls.handshake_first_fallback,
                        stream.peek(&mut first_byte)
                    )
                    .await,
                    Ok(Ok(count)) if count > 0
                );
                send_info_before_tls = !client_started_tls;
            }
        } else {
            send_info_before_tls = true;
        }
    }
    if send_info_before_tls && shared.tls.as_ref().is_some_and(|tls| tls.handshake_first) {
        // Upstream restores the original (allow_non_tls-aware) TLSRequired
        // value when the handshake-first fallback delay expires and
        // regenerates INFO before sending it.
        info = shared.info_bytes(cid, &peer_ip, false, client.nonce.as_deref(), false, false);
    }
    let (read_half, write_half, queue_info): (BoxedRead, BoxedWrite, bool) =
        if let Some(tls) = shared.tls.as_ref() {
            if send_info_before_tls {
                if stream.write_all(&info).await.is_err() {
                    finalize_closed_client(&shared, &client, ClosedReason::WriteError);
                    drop(tx);
                    drop(client);
                    return;
                }
                let wants_tls = if shared.config.allow_non_tls {
                    let mut first_byte = [0u8; 1];
                    matches!(
                        tokio::time::timeout(tls.timeout, stream.peek(&mut first_byte)).await,
                        Ok(Ok(count)) if count > 0 && first_byte[0] == 0x16
                    )
                } else {
                    true
                };
                if !wants_tls {
                    let (read, write) = tokio::io::split(stream);
                    (Box::new(read), Box::new(write), false)
                } else {
                    let Some(tls_stream) = accept_client_tls(tls, stream).await else {
                        finalize_closed_client(&shared, &client, ClosedReason::TlsHandshakeFailure);
                        drop(tx);
                        drop(client);
                        return;
                    };
                    used_tls = true;
                    tls_info = capture_tls_info(&tls_stream);
                    let (read, write) = tokio::io::split(tls_stream);
                    (Box::new(read), Box::new(write), false)
                }
            } else {
                let Some(tls_stream) = accept_client_tls(tls, stream).await else {
                    finalize_closed_client(&shared, &client, ClosedReason::TlsHandshakeFailure);
                    drop(tx);
                    drop(client);
                    return;
                };
                used_tls = true;
                tls_info = capture_tls_info(&tls_stream);
                let (read, write) = tokio::io::split(tls_stream);
                (Box::new(read), Box::new(write), true)
            }
        } else {
            let (read, write) = tokio::io::split(stream);
            (Box::new(read), Box::new(write), true)
        };

    let peer_certificate = tls_info
        .as_ref()
        .and_then(|info| info.peer_certificates.first())
        .map(Vec::as_slice);
    if used_tls
        && let Some(tls) = shared.tls.as_ref()
        && !pinned_certificate_matches(&tls.pinned_certs, peer_certificate)
    {
        finalize_closed_client(&shared, &client, ClosedReason::TlsHandshakeFailure);
        drop(tx);
        drop(client);
        return;
    }
    if let Some(mut info) = tls_info {
        info.tls_first = used_tls && !send_info_before_tls;
        client.set_tls_info(info);
    }
    let pending_info = queue_info.then_some(info);
    drop(tx);
    run_client_session(
        read_half,
        write_half,
        cid,
        client,
        peer_ip,
        shared,
        shutdown,
        rx,
        pending_info,
        None,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn run_client_session(
    read_half: BoxedRead,
    write_half: BoxedWrite,
    cid: u64,
    client: Arc<ClientShared>,
    peer_ip: String,
    shared: Arc<ServerShared>,
    mut shutdown: watch::Receiver<bool>,
    rx: mpsc::UnboundedReceiver<Bytes>,
    pending_info: Option<Bytes>,
    websocket_session: Option<HashMap<String, String>>,
) {
    let mut session_close_rx = client.session_close.subscribe();
    if let Some(info) = pending_info {
        let _ = client.send(info);
    }
    let mut writer = tokio::spawn(write_loop(
        client.pending_bytes.clone(),
        Arc::downgrade(&client),
        shared.config.write_deadline,
        shared.config.write_timeout.for_client(),
        write_half,
        rx,
    ));
    let mut reader = BufReader::with_capacity(8 * 1024, read_half);
    let max_line = shared.max_line_bytes();
    let is_websocket = websocket_session.is_some();
    let auth_required = if is_websocket {
        shared
            .config
            .websocket
            .as_ref()
            .is_some_and(|websocket| shared.config.websocket_auth_required(websocket))
    } else {
        shared.config.auth_required()
    };
    let auth_timeout = if is_websocket {
        shared
            .config
            .websocket
            .as_ref()
            .and_then(|websocket| websocket.auth_timeout)
            .filter(|timeout| !timeout.is_zero())
            .unwrap_or(shared.config.auth_timeout)
    } else {
        shared.config.auth_timeout
    };
    // Upstream `processPingTimer` first copies the server-wide interval and
    // then replaces it with `Websocket.PingInterval` only for WebSocket
    // clients when the WebSocket-specific value is non-zero.
    let ping_interval = if is_websocket {
        shared
            .config
            .websocket
            .as_ref()
            .map(|websocket| websocket.ping_interval)
            .filter(|interval| !interval.is_zero())
            .unwrap_or(shared.config.ping_interval)
    } else {
        shared.config.ping_interval
    };
    let mut auth_deadline = auth_required.then(|| tokio::time::Instant::now() + auth_timeout);
    let mut authorized = !auth_required;
    let mut keepalive: Option<JoinHandle<()>> = None;
    let mut close_reason = ClosedReason::ClientClosed;
    let mut stall_elapsed = Duration::ZERO;

    'session: loop {
        if reader.buffer().is_empty() {
            stall_elapsed = Duration::ZERO;
        }
        let line_result = tokio::select! {
            _ = shutdown.wait_for(|value| *value) => {
                close_reason = ClosedReason::ServerShutdown;
                break;
            }
            _ = session_close_rx.wait_for(|value| *value) => {
                if let Some(reason) = client.slow_consumer_close_reason() {
                    close_reason = reason;
                } else if client.stale_connection.load(Ordering::Relaxed) {
                    close_reason = ClosedReason::StaleConnection;
                }
                break;
            }
            _ = async {
                match auth_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                send_error(&client, "Authentication Timeout");
                close_reason = ClosedReason::AuthenticationTimeout;
                break;
            }
            result = read_control_line(&mut reader, max_line) => result,
        };
        let line = match line_result {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(ReadLineError::TooLong) => {
                send_error(&client, "maximum control line exceeded");
                close_reason = ClosedReason::MaxControlLineExceeded;
                break;
            }
            Err(ReadLineError::Io) => {
                close_reason = ClosedReason::ReadError;
                break;
            }
        };

        let mut end = line.len();
        if end > 0 && line[end - 1] == b'\n' {
            end -= 1;
            if end > 0 && line[end - 1] == b'\r' {
                end -= 1;
            }
        }
        let text = match std::str::from_utf8(&line[..end]) {
            Ok(text) => text,
            Err(_) => {
                send_error(&client, "Unknown Protocol Operation");
                close_reason = ClosedReason::ProtocolViolation;
                break;
            }
        };
        let (is_connect, argument_len) = control_arg_len(text);
        let limit = if is_connect {
            shared.config.max_connect_line
        } else {
            shared.config.max_control_line
        };
        if argument_len > limit {
            send_error(&client, "maximum control line exceeded");
            close_reason = ClosedReason::MaxControlLineExceeded;
            break;
        }

        let command = match parse_command(text) {
            Ok(command) => command,
            Err(ParseCommandError::UnknownProtocol) => {
                send_error(&client, "Unknown Protocol Operation");
                close_reason = ClosedReason::ProtocolViolation;
                break;
            }
            Err(ParseCommandError::Malformed) => {
                close_reason = ClosedReason::ProtocolViolation;
                break;
            }
        };

        if !authorized && !matches!(&command, Command::Connect(_)) {
            send_error(&client, "Authorization Violation");
            close_reason = ClosedReason::AuthenticationFailure;
            break;
        }
        if matches!(
            &command,
            Command::Ping
                | Command::Sub { .. }
                | Command::Unsub { .. }
                | Command::Pub { .. }
                | Command::Hpub { .. }
        ) {
            client.touch_activity();
        }

        match command {
            Command::Ping => {
                // Upstream sets firstPongSent on the first PING after
                // CONNECT regardless of protocol, then only emits the async
                // INFO when protocol >= 1. A later second CONNECT that raises
                // protocol therefore cannot retroactively trigger it.
                let send_connect_info = if client.connect_received.load(Ordering::Acquire) {
                    let first_ping = !client.first_pong_sent.swap(true, Ordering::AcqRel);
                    first_ping && client.protocol.load(Ordering::Relaxed) >= 1
                } else {
                    false
                };
                let _ = client.send(Bytes::from_static(PONG));
                if send_connect_info {
                    let _ = client.send(shared.info_bytes(
                        cid,
                        &peer_ip,
                        true,
                        None,
                        is_websocket,
                        false,
                    ));
                }
            }
            Command::Pong => {
                client.ping_out.store(0, Ordering::Relaxed);
                client.rtt_known.store(true, Ordering::Relaxed);
                client.record_rtt_pong();
            }
            Command::Connect(raw) => {
                // Upstream clears the auth timer before JSON unmarshalling
                // even if the CONNECT is ultimately rejected or malformed.
                auth_deadline = None;
                let current = load_options(&client);
                let options = match parse_connect_options(&raw, current) {
                    Ok(options) => options,
                    Err(()) => {
                        close_reason = ClosedReason::ProtocolViolation;
                        break;
                    }
                };
                let was_connected = client.connect_received.load(Ordering::Acquire);
                if was_connected {
                    let mut state = lock_state(&shared.state);
                    state.clear_client_subs(client.id);
                }
                store_options(&client, &options);
                client.connect_received.store(true, Ordering::Release);

                let tls_map_required =
                    !shared.config.users.is_empty() && shared.config.tls_map_enabled(is_websocket);
                let nkey_auth_supplied = options
                    .nkey
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
                    && !shared.config.nkey_users.is_empty();
                let auth_result = if tls_map_required && !nkey_auth_supplied {
                    client.peer_certificate().and_then(|certificate| {
                        shared
                            .config
                            .authenticate_tls_map(&certificate, is_websocket)
                    })
                } else if let (Some(cookies), Some(websocket)) =
                    (websocket_session.as_ref(), shared.config.websocket.as_ref())
                {
                    shared.config.authenticate_websocket(
                        websocket,
                        cookies,
                        options.username.as_deref(),
                        options.password.as_deref(),
                        options.token.as_deref(),
                        options.nkey.as_deref(),
                        options.signature.as_deref(),
                        options.jwt.as_deref(),
                        client.nonce.as_deref(),
                    )
                } else {
                    shared.config.authenticate_connect(
                        options.username.as_deref(),
                        options.password.as_deref(),
                        options.token.as_deref(),
                        options.nkey.as_deref(),
                        options.signature.as_deref(),
                        options.jwt.as_deref(),
                        client.nonce.as_deref(),
                    )
                };
                let Some((authorized_user, permissions)) = auth_result else {
                    send_error(&client, "Authorization Violation");
                    close_reason = ClosedReason::AuthenticationFailure;
                    break;
                };
                client.set_permissions(permissions);
                client.set_authorized_user(authorized_user);
                authorized = true;

                // ClientProtoZero..=ClientProtoInfo in v2.15.4 are 0..=1.
                if !(0..=1).contains(&options.protocol) {
                    send_error(&client, "invalid client protocol");
                    close_reason = ClosedReason::BadClientProtocolVersion;
                    break;
                }
                if options.no_responders && !options.headers {
                    send_error(&client, "no responders requires headers support");
                    close_reason = ClosedReason::NoRespondersRequiresHeaders;
                    break;
                }
                if options.verbose {
                    let _ = client.send(Bytes::from_static(OK));
                }
                client.mark_connect_rtt();
                if let Some(previous) = keepalive.take() {
                    previous.abort();
                    let _ = previous.await;
                }
                keepalive = Some(tokio::spawn(keepalive_task(
                    client.clone(),
                    ping_interval,
                    shared.config.max_pings_out,
                    client.session_close.clone(),
                    session_close_rx.clone(),
                    shutdown.clone(),
                )));
            }
            Command::Sub {
                subject,
                queue,
                sid,
            } => {
                let permissions = client.permissions_snapshot();
                if !permissions.allows_subscribe_with_queue(&subject, queue.as_deref()) {
                    let message = match queue.as_deref() {
                        Some(queue) => format!(
                            "Permissions Violation for Subscription to \"{subject}\" using queue \"{queue}\""
                        ),
                        None => {
                            format!("Permissions Violation for Subscription to \"{subject}\"")
                        }
                    };
                    send_error(&client, &message);
                    continue 'session;
                }
                let mut state = lock_state(&shared.state);
                let at_limit = shared.config.max_subscriptions.is_some_and(|limit| {
                    state
                        .clients
                        .get(&client.id)
                        .is_some_and(|record| record.sids.len() >= limit)
                });
                if at_limit {
                    drop(state);
                    send_error(&client, "maximum subscriptions exceeded");
                    continue 'session;
                }
                let duplicate = state
                    .clients
                    .get(&client.id)
                    .is_some_and(|record| record.sids.contains_key(&sid));
                if duplicate {
                    drop(state);
                    if client.verbose.load(Ordering::Relaxed) {
                        let _ = client.send(Bytes::from_static(OK));
                    }
                    continue 'session;
                }
                if !is_valid_subject(&subject) {
                    drop(state);
                    send_error(&client, "Invalid Subject");
                    continue 'session;
                }
                let id = state.next_sub_id;
                state.next_sub_id = state.next_sub_id.wrapping_add(1);
                if state
                    .sublist
                    .insert(id, &subject, queue.as_deref())
                    .is_err()
                {
                    drop(state);
                    send_error(&client, "Invalid Subject");
                    continue 'session;
                }
                let push_subject = subject.clone();
                state.subs.insert(
                    id,
                    Subscription {
                        id,
                        client_id: client.id,
                        sid: sid.clone(),
                        subject,
                        queue,
                        max: 0,
                        delivered: 0,
                    },
                );
                if let Some(record) = state.clients.get_mut(&client.id) {
                    record.sids.insert(sid, id);
                    record.sub_order.push(id);
                }
                js_trigger_push_for_subject(&mut state, &push_subject);
                drop(state);
                if client.verbose.load(Ordering::Relaxed) {
                    let _ = client.send(Bytes::from_static(OK));
                }
            }
            Command::Unsub { sid, max } => {
                let mut state = lock_state(&shared.state);
                let sub_id = state
                    .clients
                    .get(&client.id)
                    .and_then(|record| record.sids.get(&sid).copied());
                let mut remove_id = None;
                if let Some(sub_id) = sub_id {
                    let sub = state.subs.get_mut(&sub_id);
                    if let Some(sub) = sub {
                        match max {
                            Some(limit) if limit > 0 && limit > sub.delivered => {
                                sub.max = limit;
                            }
                            _ => remove_id = Some(sub_id),
                        }
                    }
                }
                let verbose = client.verbose.load(Ordering::Relaxed);
                if verbose {
                    let _ = client.send(Bytes::from_static(OK));
                }
                if let Some(sub_id) = remove_id {
                    state.remove_sub(sub_id);
                }
            }
            Command::Pub {
                subject,
                reply,
                size,
            } => {
                if client.pedantic.load(Ordering::Relaxed) && !is_valid_literal_subject(&subject) {
                    send_error(&client, "Invalid Publish Subject");
                }
                if size > shared.config.max_payload {
                    send_error(&client, "Maximum Payload Violation");
                    close_reason = ClosedReason::MaxPayloadExceeded;
                    break;
                }
                let payload =
                    match read_payload(&mut reader, size, &mut shutdown, &mut session_close_rx)
                        .await
                    {
                        PayloadResult::Data(data) => data,
                        PayloadResult::Shutdown => {
                            close_reason = ClosedReason::ServerShutdown;
                            break;
                        }
                        PayloadResult::SessionClosed => {
                            if let Some(reason) = client.slow_consumer_close_reason() {
                                close_reason = reason;
                            } else if client.stale_connection.load(Ordering::Relaxed) {
                                close_reason = ClosedReason::StaleConnection;
                            }
                            break;
                        }
                        PayloadResult::Eof => break,
                        PayloadResult::BadTerminator => {
                            send_error(&client, "Unknown Protocol Operation");
                            close_reason = ClosedReason::ProtocolViolation;
                            break;
                        }
                    };
                {
                    let mut state = lock_state(&shared.state);
                    state.stats.in_msgs = state.stats.in_msgs.saturating_add(1);
                    state.stats.in_bytes = state.stats.in_bytes.saturating_add(size as u64);
                    state.stats.in_client_msgs = state.stats.in_client_msgs.saturating_add(1);
                    state.stats.in_client_bytes =
                        state.stats.in_client_bytes.saturating_add(size as u64);
                    client.in_msgs.fetch_add(1, Ordering::Relaxed);
                    client.in_bytes.fetch_add(size as u64, Ordering::Relaxed);
                }
                if !client.allows_publish_or_response(&subject) {
                    send_error(
                        &client,
                        &format!("Permissions Violation for Publish to \"{subject}\""),
                    );
                    continue 'session;
                }
                let (stall_targets, qsub_choices) = if !shared.config.no_fast_producer_stall {
                    let state = lock_state(&shared.state);
                    state.stall_plan(&client, &subject)
                } else {
                    (Vec::new(), Vec::new())
                };
                stall_fast_producer(stall_targets, &mut stall_elapsed).await;
                let verbose = client.verbose.load(Ordering::Relaxed);
                let mut state = lock_state(&shared.state);
                if verbose {
                    let _ = client.send(Bytes::from_static(OK));
                }
                publish_client_message(
                    &shared,
                    &mut state,
                    &client,
                    &subject,
                    reply.as_deref(),
                    None,
                    payload.as_slice(),
                    &qsub_choices,
                );
            }
            Command::Hpub {
                subject,
                reply,
                header_len,
                total_len,
            } => {
                // `processHeaderPub` rejects before consuming the payload.
                if !client.headers.load(Ordering::Relaxed) {
                    close_reason = ClosedReason::ProtocolViolation;
                    break;
                }
                if client.pedantic.load(Ordering::Relaxed) && !is_valid_literal_subject(&subject) {
                    send_error(&client, "Invalid Publish Subject");
                }
                if total_len > shared.config.max_payload {
                    send_error(&client, "Maximum Payload Violation");
                    close_reason = ClosedReason::MaxPayloadExceeded;
                    break;
                }
                let data = match read_payload(
                    &mut reader,
                    total_len,
                    &mut shutdown,
                    &mut session_close_rx,
                )
                .await
                {
                    PayloadResult::Data(data) => data,
                    PayloadResult::Shutdown => {
                        close_reason = ClosedReason::ServerShutdown;
                        break;
                    }
                    PayloadResult::SessionClosed => {
                        if let Some(reason) = client.slow_consumer_close_reason() {
                            close_reason = reason;
                        } else if client.stale_connection.load(Ordering::Relaxed) {
                            close_reason = ClosedReason::StaleConnection;
                        }
                        break;
                    }
                    PayloadResult::Eof => {
                        break;
                    }
                    PayloadResult::BadTerminator => {
                        send_error(&client, "Unknown Protocol Operation");
                        close_reason = ClosedReason::ProtocolViolation;
                        break;
                    }
                };
                let (headers, payload) = data.split_at(header_len);
                {
                    let mut state = lock_state(&shared.state);
                    state.stats.in_msgs = state.stats.in_msgs.saturating_add(1);
                    state.stats.in_bytes = state.stats.in_bytes.saturating_add(total_len as u64);
                    state.stats.in_client_msgs = state.stats.in_client_msgs.saturating_add(1);
                    state.stats.in_client_bytes =
                        state.stats.in_client_bytes.saturating_add(total_len as u64);
                    client.in_msgs.fetch_add(1, Ordering::Relaxed);
                    client
                        .in_bytes
                        .fetch_add(total_len as u64, Ordering::Relaxed);
                }
                if !client.allows_publish_or_response(&subject) {
                    send_error(
                        &client,
                        &format!("Permissions Violation for Publish to \"{subject}\""),
                    );
                    continue 'session;
                }
                let (stall_targets, qsub_choices) = if !shared.config.no_fast_producer_stall {
                    let state = lock_state(&shared.state);
                    state.stall_plan(&client, &subject)
                } else {
                    (Vec::new(), Vec::new())
                };
                stall_fast_producer(stall_targets, &mut stall_elapsed).await;
                let verbose = client.verbose.load(Ordering::Relaxed);
                let mut state = lock_state(&shared.state);
                if verbose {
                    let _ = client.send(Bytes::from_static(OK));
                }
                publish_client_message(
                    &shared,
                    &mut state,
                    &client,
                    &subject,
                    reply.as_deref(),
                    Some(headers),
                    payload,
                    &qsub_choices,
                );
            }
        }
    }

    if let Some(task) = keepalive.take() {
        task.abort();
        let _ = task.await;
    }
    if let Some(reason) = client.slow_consumer_close_reason() {
        close_reason = reason;
    } else if close_reason == ClosedReason::ClientClosed
        && client.stale_connection.load(Ordering::Relaxed)
    {
        close_reason = ClosedReason::StaleConnection;
    }
    finalize_closed_client(&shared, &client, close_reason);
    drop(client);
    // Buffered error/OK/PONG frames are drained by the writer because
    // dropping the final sender closes the channel without discarding it.
    // A peer that stops reading must not block graceful shutdown forever.
    tokio::select! {
        _ = &mut writer => {}
        _ = tokio::time::sleep(Duration::from_secs(2)) => {
            writer.abort();
            let _ = writer.await;
        }
    }
}

enum ReadLineError {
    TooLong,
    Io,
}

/// Read an LF-terminated control line without ever buffering more than
/// `max_bytes`. This bounds pre-auth memory use for a client that never sends
/// a newline.
async fn read_control_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<Vec<u8>>, ReadLineError> {
    let mut line = Vec::new();
    loop {
        let buffer = reader.fill_buf().await.map_err(|_| ReadLineError::Io)?;
        if buffer.is_empty() {
            return Ok(None);
        }
        if let Some(newline) = buffer.iter().position(|byte| *byte == b'\n') {
            let take = newline + 1;
            if line.len().saturating_add(take) > max_bytes {
                reader.consume(take);
                return Err(ReadLineError::TooLong);
            }
            line.extend_from_slice(&buffer[..take]);
            reader.consume(take);
            return Ok(Some(line));
        }
        let take = buffer.len();
        // Reserve one byte for a future LF when checking the bound.
        if line.len().saturating_add(take).saturating_add(1) > max_bytes {
            reader.consume(take);
            return Err(ReadLineError::TooLong);
        }
        line.extend_from_slice(buffer);
        reader.consume(take);
    }
}

enum PayloadResult {
    Data(Vec<u8>),
    BadTerminator,
    Eof,
    Shutdown,
    SessionClosed,
}

async fn read_payload<R: AsyncRead + Unpin>(
    reader: &mut R,
    size: usize,
    shutdown: &mut watch::Receiver<bool>,
    session_close_rx: &mut watch::Receiver<bool>,
) -> PayloadResult {
    let Some(buffer_size) = size.checked_add(2) else {
        return PayloadResult::Eof;
    };
    let mut data = vec![0u8; buffer_size];
    let read = reader.read_exact(&mut data);
    tokio::pin!(read);
    let result = tokio::select! {
        _ = shutdown.wait_for(|value| *value) => return PayloadResult::Shutdown,
        _ = session_close_rx.wait_for(|value| *value) => return PayloadResult::SessionClosed,
        result = &mut read => result,
    };
    if result.is_err() {
        return PayloadResult::Eof;
    }
    if &data[size..] != b"\r\n" {
        return PayloadResult::BadTerminator;
    }
    data.truncate(size);
    PayloadResult::Data(data)
}

fn send_error(client: &ClientShared, message: &str) {
    let _ = client.send(Bytes::from(format!("-ERR '{message}'\r\n")));
}

impl State {
    fn remove_sub(&mut self, id: u64) -> Option<Subscription> {
        let subscription = self.subs.remove(&id)?;
        self.sublist
            .remove(id, &subscription.subject, subscription.queue.as_deref());
        if let Some(record) = self.clients.get_mut(&subscription.client_id) {
            if record.sids.get(&subscription.sid) == Some(&id) {
                record.sids.remove(&subscription.sid);
            }
            record.sub_order.retain(|value| *value != id);
        }
        self.js_refresh_push_bindings();
        self.js_prune_orphan_pull_waiters();
        Some(subscription)
    }

    fn clear_client_subs(&mut self, client_id: u64) {
        let Some(record) = self.clients.get(&client_id) else {
            return;
        };
        let ids: Vec<u64> = record.sub_order.clone();
        let mut batch = Vec::with_capacity(ids.len());
        for id in ids {
            let Some(subscription) = self.subs.remove(&id) else {
                continue;
            };
            batch.push((
                subscription.id,
                subscription.subject.clone(),
                subscription.queue.clone(),
            ));
        }
        if let Some(record) = self.clients.get_mut(&client_id) {
            record.sids.clear();
            record.sub_order.clear();
        }
        if !batch.is_empty() {
            // Upstream `clearAccountSubs`/`clearClientSubs` uses
            // `Sublist.RemoveBatch`: all subscriptions disappear, the entire
            // account front cache is invalidated (including results cached
            // for other clients), and genid advances once.
            self.sublist.remove_batch(&batch);
        }
        self.js_refresh_push_bindings();
        self.js_prune_orphan_pull_waiters();
    }

    fn js_prune_orphan_pull_waiters(&mut self) {
        let keys: Vec<(String, String)> = self.js_pull_waiters.keys().cloned().collect();
        for key in keys {
            let keep: Vec<bool> = match self.js_pull_waiters.get(&key) {
                Some(queue) => queue
                    .iter()
                    .map(|waiter| js_has_delivery_interest(self, &waiter.reply))
                    .collect(),
                None => continue,
            };
            let removed = keep.iter().filter(|keep| !**keep).count();
            if removed == 0 {
                continue;
            }
            let mut keep = keep.into_iter();
            if let Some(queue) = self.js_pull_waiters.get_mut(&key) {
                queue.retain(|_| keep.next().unwrap_or(true));
            }
            if self
                .js_pull_waiters
                .get(&key)
                .is_some_and(VecDeque::is_empty)
            {
                self.js_pull_waiters.remove(&key);
            }
            if let Some(consumer) = self
                .js_streams
                .get_mut(&key.0)
                .and_then(|stream| stream.consumers.get_mut(&key.1))
            {
                consumer.waiting_count = consumer.waiting_count.saturating_sub(removed);
            }
        }
    }

    fn js_refresh_push_bindings(&mut self) {
        let updates: Vec<(String, String, bool)> = self
            .js_streams
            .iter()
            .flat_map(|(stream_name, stream)| {
                stream
                    .consumers
                    .iter()
                    .filter_map(|(consumer_name, consumer)| {
                        let deliver_subject = consumer
                            .config
                            .get("deliver_subject")
                            .and_then(Value::as_str)?;
                        Some((
                            stream_name.clone(),
                            consumer_name.clone(),
                            js_has_delivery_interest(self, deliver_subject),
                        ))
                    })
            })
            .collect();
        for (stream_name, consumer_name, bound) in updates {
            if let Some(consumer) = self
                .js_streams
                .get_mut(&stream_name)
                .and_then(|stream| stream.consumers.get_mut(&consumer_name))
            {
                consumer.push_bound = bound;
            }
        }
    }

    fn stall_wait_for_target(
        &self,
        target: &Arc<ClientShared>,
        subject: &str,
        queue: Option<&str>,
    ) -> Option<StallWait> {
        if target
            .permissions_snapshot()
            .denies_delivery_with_queue(subject, queue)
        {
            return None;
        }
        if target.max_pending <= 0 {
            return None;
        }
        let (gate, pending) = target.stall_snapshot()?;
        Some(StallWait {
            target: target.clone(),
            gate,
            pending,
            max_pending: target.max_pending as u64,
        })
    }

    /// Match without touching sublist counters/cache, choose each queue group's
    /// start index once, and collect the gated targets that would be stalled.
    /// The chosen starts are passed to the real publish so the selected queue
    /// candidate does not change between planning and delivery.
    fn stall_plan(
        &self,
        producer: &ClientShared,
        subject: &str,
    ) -> (Vec<StallWait>, Vec<QueueChoice>) {
        let result = self.sublist.preview_match(subject);
        let mut targets = Vec::new();
        for sub_id in result.psubs {
            let Some(subscription) = self.subs.get(&sub_id) else {
                continue;
            };
            if subscription.client_id == producer.id && !producer.echo.load(Ordering::Relaxed) {
                continue;
            }
            let Some(record) = self.clients.get(&subscription.client_id) else {
                continue;
            };
            if let Some(wait) =
                self.stall_wait_for_target(&record.shared, subject, subscription.queue.as_deref())
            {
                targets.push(wait);
            }
        }

        let mut choices = Vec::new();
        for group in result.qsubs {
            if group.is_empty() {
                continue;
            }
            let start = fastrand::usize(..group.len());
            choices.push(QueueChoice {
                group: group.clone(),
                start,
            });
            for offset in 0..group.len() {
                let sub_id = group[(start + offset) % group.len()];
                let Some(subscription) = self.subs.get(&sub_id) else {
                    continue;
                };
                if subscription.client_id == producer.id && !producer.echo.load(Ordering::Relaxed) {
                    continue;
                }
                let Some(record) = self.clients.get(&subscription.client_id) else {
                    continue;
                };
                let target = &record.shared;
                if target
                    .permissions_snapshot()
                    .denies_delivery_with_queue(subject, subscription.queue.as_deref())
                {
                    continue;
                }
                if let Some((gate, pending)) = target.stall_snapshot() {
                    targets.push(StallWait {
                        target: target.clone(),
                        gate,
                        pending,
                        max_pending: target.max_pending as u64,
                    });
                }
                break;
            }
        }
        (targets, choices)
    }

    fn deliver(
        &mut self,
        sub_id: u64,
        subject: &str,
        reply: Option<&str>,
        headers: Option<&[u8]>,
        payload: &[u8],
        drop_if_stalled: bool,
    ) -> bool {
        let Some(subscription) = self.subs.get(&sub_id).cloned() else {
            return false;
        };
        let Some(target) = self
            .clients
            .get(&subscription.client_id)
            .map(|record| record.shared.clone())
        else {
            return false;
        };
        if target
            .permissions_snapshot()
            .denies_delivery_with_queue(subject, subscription.queue.as_deref())
        {
            return false;
        }
        if drop_if_stalled && target.stall_snapshot().is_some() {
            return false;
        }
        let frame = build_frame(
            subject,
            reply,
            &subscription.sid,
            target.headers.load(Ordering::Relaxed),
            headers,
            payload,
        );
        let delivered_bytes = headers.map_or(0, |value| value.len() as u64) + payload.len() as u64;
        if !target.send(frame) {
            return false;
        }
        if let Some(reply) = reply {
            target.track_response_permission(reply);
        }
        self.stats.out_msgs = self.stats.out_msgs.saturating_add(1);
        self.stats.out_bytes = self.stats.out_bytes.saturating_add(delivered_bytes);
        self.stats.out_client_msgs = self.stats.out_client_msgs.saturating_add(1);
        self.stats.out_client_bytes = self.stats.out_client_bytes.saturating_add(delivered_bytes);
        target.out_msgs.fetch_add(1, Ordering::Relaxed);
        target
            .out_bytes
            .fetch_add(delivered_bytes, Ordering::Relaxed);

        let mut remove = false;
        if let Some(current) = self.subs.get_mut(&subscription.id) {
            current.delivered = current.delivered.saturating_add(1);
            if current.max > 0 && current.delivered >= current.max {
                remove = true;
            }
        }
        if remove {
            self.remove_sub(subscription.id);
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    fn publish(
        &mut self,
        sender: &Arc<ClientShared>,
        subject: &str,
        reply: Option<&str>,
        headers: Option<&[u8]>,
        payload: &[u8],
        drop_if_stalled: bool,
        qsub_choices: &[QueueChoice],
    ) -> bool {
        self.publish_with_responders(
            sender,
            subject,
            reply,
            headers,
            payload,
            true,
            drop_if_stalled,
            qsub_choices,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_with_responders(
        &mut self,
        sender: &Arc<ClientShared>,
        subject: &str,
        reply: Option<&str>,
        headers: Option<&[u8]>,
        payload: &[u8],
        allow_no_responders: bool,
        drop_if_stalled: bool,
        qsub_choices: &[QueueChoice],
    ) -> bool {
        // Upstream `processInboundClientMsg` first consults the per-client L1
        // map `c.in.results`, keyed by literal subject and guarded by the
        // account sublist genid. Only an L1 miss calls `acc.sl.Match`, which
        // is what advances NumMatches / cache hits. Empty results are not
        // inserted into L1. An insert or removal bumps genid and invalidates
        // every client's L1 map lazily on its next publish.
        let generation = self.sublist.generation();
        let l1_valid = if let Some(record) = self.clients.get_mut(&sender.id) {
            if record.in_genid != generation {
                record.in_results.clear();
                record.in_genid = generation;
            }
            record.in_results.contains(subject)
        } else {
            false
        };
        let result = if l1_valid {
            self.sublist
                .cached_result(subject)
                .unwrap_or_else(|| self.sublist.match_subject(subject))
        } else {
            let result = self.sublist.match_subject(subject);
            if !result.is_empty() {
                if let Some(record) = self.clients.get_mut(&sender.id) {
                    record.in_results.insert(subject.to_owned());
                }
            }
            result
        };
        let mut did_deliver = false;

        for sub_id in result.psubs {
            let Some(subscription) = self.subs.get(&sub_id) else {
                continue;
            };
            if subscription.client_id == sender.id && !sender.echo.load(Ordering::Relaxed) {
                continue;
            }
            if self.deliver(sub_id, subject, reply, headers, payload, drop_if_stalled) {
                did_deliver = true;
            }
        }

        // One delivery per queue group across all matching filters. If the
        // chosen subscriber is the sender with echo disabled, or its outbound
        // queue is closed, try the next candidate just as upstream does.
        for group in result.qsubs {
            if group.is_empty() {
                continue;
            }
            let start = qsub_choices
                .iter()
                .find(|choice| choice.group == group)
                .map(|choice| choice.start % group.len())
                .unwrap_or_else(|| fastrand::usize(..group.len()));
            for offset in 0..group.len() {
                let sub_id = group[(start + offset) % group.len()];
                let Some(subscription) = self.subs.get(&sub_id) else {
                    continue;
                };
                if subscription.client_id == sender.id && !sender.echo.load(Ordering::Relaxed) {
                    continue;
                }
                if self.deliver(sub_id, subject, reply, headers, payload, drop_if_stalled) {
                    did_deliver = true;
                    break;
                }
            }
        }

        if !did_deliver && allow_no_responders {
            if let (Some(reply), true) = (
                reply.filter(|value| !value.is_empty()),
                sender.no_responders.load(Ordering::Relaxed),
            ) {
                if let Some(sid) = self.reply_sid(sender.id, reply) {
                    let frame = build_no_responders_frame(reply, &sid, subject);
                    let _ = sender.send(frame);
                }
            }
        }
        did_deliver
    }

    fn publish_internal(&mut self, subject: &str, headers: Option<&[u8]>, payload: &[u8]) -> bool {
        self.publish_internal_reply(subject, None, headers, payload)
    }

    fn publish_internal_reply(
        &mut self,
        subject: &str,
        reply: Option<&str>,
        headers: Option<&[u8]>,
        payload: &[u8],
    ) -> bool {
        let result = self.sublist.match_subject(subject);
        let mut delivered = false;
        for sub_id in result.psubs {
            if self.deliver(sub_id, subject, reply, headers, payload, false) {
                delivered = true;
            }
        }
        for group in result.qsubs {
            if let Some(sub_id) = group.first().copied() {
                if self.deliver(sub_id, subject, reply, headers, payload, false) {
                    delivered = true;
                }
            }
        }
        delivered
    }

    fn deliver_js_message(
        &mut self,
        inbox: &str,
        subject: &str,
        reply: &str,
        headers: Option<&[u8]>,
        payload: &[u8],
    ) -> bool {
        let result = self.sublist.match_subject(inbox);
        let mut delivered = false;
        for sub_id in result.psubs {
            if self.deliver(sub_id, subject, Some(reply), headers, payload, false) {
                delivered = true;
            }
        }
        for group in result.qsubs {
            if group.is_empty() {
                continue;
            }
            // Upstream JetStream push delivery goes through the account
            // sublist's queue selection, which starts at a random member and
            // falls through to the next member on a failed deliver. Choosing
            // only group.first() serialized all push deliver_group traffic
            // onto whichever subscriber happened to have the lowest id.
            let start = fastrand::usize(..group.len());
            for offset in 0..group.len() {
                let sub_id = group[(start + offset) % group.len()];
                if self.deliver(sub_id, subject, Some(reply), headers, payload, false) {
                    delivered = true;
                    break;
                }
            }
        }
        delivered
    }

    fn reply_sid(&mut self, client_id: u64, reply: &str) -> Option<String> {
        let result = self.sublist.match_subject(reply);
        for sub_id in result.psubs {
            if let Some(subscription) = self.subs.get(&sub_id) {
                if subscription.client_id == client_id {
                    return Some(subscription.sid.clone());
                }
            }
        }
        None
    }
}

fn build_frame(
    subject: &str,
    reply: Option<&str>,
    sid: &str,
    target_headers: bool,
    headers: Option<&[u8]>,
    payload: &[u8],
) -> Bytes {
    let has_headers = headers.is_some_and(|header| !header.is_empty());
    let header = headers.filter(|header| !header.is_empty());
    let mut frame = Vec::with_capacity(
        subject.len() + sid.len() + payload.len() + header.map_or(0, <[u8]>::len) + 64,
    );
    {
        use std::io::Write as _;
        if has_headers && target_headers {
            let header = header.expect("checked above");
            let total = header.len() + payload.len();
            let _ = write!(frame, "HMSG {subject} {sid}");
            if let Some(reply) = reply {
                let _ = write!(frame, " {reply}");
            }
            let _ = write!(frame, " {} {total}\r\n", header.len());
            frame.extend_from_slice(header);
        } else {
            let _ = write!(frame, "MSG {subject} {sid}");
            if let Some(reply) = reply {
                let _ = write!(frame, " {reply}");
            }
            let _ = write!(frame, " {}\r\n", payload.len());
            // A client that did not negotiate headers receives only the
            // payload portion, mirroring deliverMsg's msg[c.pa.hdr:] slice.
        }
    }
    frame.extend_from_slice(payload);
    frame.extend_from_slice(b"\r\n");
    Bytes::from(frame)
}

fn build_no_responders_frame(reply: &str, sid: &str, subject: &str) -> Bytes {
    let header_len = 32 + subject.len();
    let mut frame = Vec::with_capacity(reply.len() + sid.len() + header_len + 32);
    {
        use std::io::Write as _;
        let _ = write!(
            frame,
            "HMSG {reply} {sid} {header_len} {header_len}\r\nNATS/1.0 503\r\nNats-Subject: {subject}\r\n\r\n"
        );
    }
    frame.extend_from_slice(b"\r\n");
    Bytes::from(frame)
}

/// Encode a public NKey-shaped identifier: prefix byte, 32 random bytes, and
/// CRC16-XMODEM, rendered with unpadded RFC 4648 base32. nats-server IDs are
/// 56-character strings starting with `N`.
fn encode_nkey(prefix: u8) -> String {
    let mut public = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut public);
    let mut data = Vec::with_capacity(35);
    data.push(prefix);
    data.extend_from_slice(&public);
    let checksum = crc16_xmodem(&data);
    data.extend_from_slice(&checksum.to_le_bytes());
    base32_encode(&data)
}

fn crc16_xmodem(data: &[u8]) -> u16 {
    let mut crc = 0u16;
    for byte in data {
        crc ^= u16::from(*byte) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
        }
    }
    crc
}

fn base32_encode(data: &[u8]) -> String {
    const ALPHABET: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    let mut output = String::with_capacity(data.len().div_ceil(5) * 8);
    let mut buffer = 0u32;
    let mut bits = 0u32;
    for byte in data {
        buffer = (buffer << 8) | u32::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            output.push(ALPHABET[((buffer >> bits) & 31) as usize] as char);
        }
        buffer &= (1u32 << bits) - 1;
    }
    if bits > 0 {
        output.push(ALPHABET[((buffer << (5 - bits)) & 31) as usize] as char);
    }
    output
}

fn js_now() -> String {
    format_rfc3339(SystemTime::now())
}

fn js_unix_ms_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

fn js_instant_to_unix_ms(at: tokio::time::Instant) -> u64 {
    let now = tokio::time::Instant::now();
    let now_ms = js_unix_ms_now();
    if at >= now {
        now_ms.saturating_add((at - now).as_millis().min(u64::MAX as u128) as u64)
    } else {
        now_ms.saturating_sub((now - at).as_millis().min(u64::MAX as u128) as u64)
    }
}

fn js_unix_ms_to_instant(unix_ms: u64) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    let now_ms = js_unix_ms_now();
    if unix_ms >= now_ms {
        now + Duration::from_millis(unix_ms - now_ms)
    } else {
        now.checked_sub(Duration::from_millis(now_ms - unix_ms))
            .unwrap_or(now)
    }
}

fn js_rfc3339_to_instant(value: &str) -> Option<tokio::time::Instant> {
    let timestamp =
        time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).ok()?;
    let age = SystemTime::now()
        .duration_since(SystemTime::from(timestamp))
        .unwrap_or_default();
    let now = tokio::time::Instant::now();
    Some(now.checked_sub(age).unwrap_or(now))
}

fn js_record_size(subject: &str, headers: Option<&[u8]>, payload: &[u8]) -> u64 {
    (subject.len() + headers.map_or(0, <[u8]>::len) + payload.len() + 16) as u64
}

/// Upstream `fileStoreMsgSizeRaw` accounts for the on-disk record framing:
/// total length (4), sequence (8), timestamp (8), subject length (2), subject,
/// optional header length (4) + headers, payload and checksum (8).
fn js_file_record_size(subject: &str, headers: Option<&[u8]>, payload: &[u8]) -> u64 {
    let header_len = headers.map_or(0, <[u8]>::len);
    let header_bytes = if header_len == 0 { 0 } else { 4 + header_len };
    (22 + subject.len() + header_bytes + payload.len() + 8) as u64
}

fn js_storage_record_size(
    storage: &str,
    subject: &str,
    headers: Option<&[u8]>,
    payload: &[u8],
) -> u64 {
    if storage == "file" {
        js_file_record_size(subject, headers, payload)
    } else {
        js_record_size(subject, headers, payload)
    }
}

fn js_terminate_pending_for_removed_message(stream: &mut JsStream, seq: u64, subject: &str) {
    // Upstream's storage update callback calls `decStreamPending(seq, subj)`
    // for consumers whose filter matches the removed message, which turns a
    // matching pending delivery into a scoped explicit termination.
    let now = js_now();
    for consumer in stream.consumers.values_mut() {
        if !js_subject_matches_filters(subject, &consumer.filter_subjects) {
            continue;
        }
        if let Some(pending) = consumer.pending.remove(&seq) {
            if pending.store_pending {
                js_recompute_ack_floor(consumer);
            }
            consumer.ack_last_active = Some(now.clone());
        }
    }
}

fn js_purge_all_consumers(stream: &mut JsStream, new_first_seq: u64) {
    // Upstream `consumer.purge` for a full stream purge: move the consumer
    // cursor to the new first seq, drop pending at/below that floor, and when
    // pending becomes empty set ack_floor to the last delivered consumer seq
    // and newFirstSeq-1.
    let now = js_now();
    for consumer in stream.consumers.values_mut() {
        consumer.next_seq = consumer.next_seq.max(new_first_seq);
        consumer.delivered_stream_seq = consumer
            .delivered_stream_seq
            .max(consumer.next_seq.saturating_sub(1));
        let had_pending = !consumer.pending.is_empty();
        let purge_floor = new_first_seq.saturating_sub(1);
        consumer
            .pending
            .retain(|stream_seq, _| *stream_seq > purge_floor);
        if consumer.pending.is_empty() {
            consumer.ack_floor_consumer_seq = consumer.delivered_consumer_seq;
            consumer.ack_floor_stream_seq = purge_floor;
        } else {
            js_recompute_ack_floor(consumer);
        }
        if had_pending {
            consumer.ack_last_active = Some(now.clone());
        }
    }
}

fn js_is_subject_delete_marker(headers: Option<&[u8]>) -> bool {
    js_header_value(headers, "Nats-Marker-Reason").is_some_and(|value| !value.is_empty())
        || js_header_value(headers, "KV-Operation") == Some("PURGE")
}

/// Upstream `stream.purgeLocked` -> `consumer.purge` for a filtered, sequence
/// or keep purge (also used by the rollup sub purge performed after storing a
/// message): advance consumer cursors and ack floors over the purged range and
/// drop pending entries that can no longer be delivered.
fn js_purge_stream_consumers(stream: &mut JsStream, purge_subject: &str) {
    let filtered_first = if purge_subject.is_empty() {
        stream.first_seq
    } else {
        stream
            .messages
            .values()
            .filter(|message| subject_matches_filter(&message.subject, purge_subject))
            .map(|message| message.seq)
            .min()
            .unwrap_or(0)
    };
    let lseq = stream.last_seq;
    let now = js_now();
    let first_seq = stream.first_seq;
    for consumer in stream.consumers.values_mut() {
        let (do_purge, is_wider, mut start) = if purge_subject.is_empty() {
            (true, false, first_seq)
        } else if consumer.filter_subjects.is_empty() {
            (true, true, first_seq)
        } else {
            let equal_or_subset = consumer
                .filter_subjects
                .iter()
                .any(|filter| filter_covers(purge_subject, filter));
            if equal_or_subset {
                let all_subset = consumer
                    .filter_subjects
                    .iter()
                    .all(|filter| filter_covers(purge_subject, filter));
                if all_subset {
                    (true, false, filtered_first)
                } else {
                    (true, true, first_seq)
                }
            } else if consumer
                .filter_subjects
                .iter()
                .any(|filter| subject_matches_filter(purge_subject, filter))
            {
                (true, true, first_seq)
            } else {
                (false, false, 0)
            }
        };
        if !do_purge {
            continue;
        }
        if start == 0 && !is_wider {
            start = lseq.saturating_add(1);
        }
        consumer.next_seq = consumer.next_seq.max(start);
        consumer.delivered_stream_seq = consumer
            .delivered_stream_seq
            .max(consumer.next_seq.saturating_sub(1));
        if consumer.ack_floor_stream_seq < start {
            consumer.ack_floor_stream_seq = start.saturating_sub(1);
        }
        let mut removed_any = false;
        let pending_seqs: Vec<u64> = consumer.pending.keys().copied().collect();
        for seq in pending_seqs {
            let Some(first_consumer_seq) = consumer
                .pending
                .get(&seq)
                .map(|pending| pending.first_consumer_seq)
            else {
                continue;
            };
            if seq <= consumer.ack_floor_stream_seq {
                if first_consumer_seq > consumer.ack_floor_consumer_seq {
                    consumer.ack_floor_consumer_seq = first_consumer_seq;
                }
                consumer.pending.remove(&seq);
                removed_any = true;
            } else if is_wider && !stream.messages.contains_key(&seq) {
                consumer.pending.remove(&seq);
                removed_any = true;
                if first_consumer_seq == consumer.ack_floor_consumer_seq.saturating_add(1) {
                    consumer.ack_floor_consumer_seq = first_consumer_seq;
                    consumer.ack_floor_stream_seq = seq;
                    if consumer.delivered_consumer_seq > first_consumer_seq {
                        if let Some((next_stream_seq, next_pending)) =
                            consumer.pending.iter().next()
                        {
                            consumer.ack_floor_consumer_seq =
                                next_pending.first_consumer_seq.saturating_sub(1);
                            consumer.ack_floor_stream_seq = next_stream_seq.saturating_sub(1);
                        }
                    }
                }
            }
        }
        if consumer.pending.is_empty() {
            consumer.ack_floor_consumer_seq = consumer.delivered_consumer_seq;
            consumer.ack_floor_stream_seq = start.saturating_sub(1);
        }
        if removed_any {
            consumer.ack_last_active = Some(now.clone());
        }
    }
}

fn js_expire_stream(stream: &mut JsStream) -> Vec<String> {
    let max_age = stream
        .config
        .get("max_age")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let max_age = (max_age > 0).then(|| Duration::from_nanos(max_age));
    let allow_msg_ttl = stream
        .config
        .get("allow_msg_ttl")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let subject_delete_marker_ttl = stream
        .config
        .get("subject_delete_marker_ttl")
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0);
    let sdm_seconds = (subject_delete_marker_ttl / 1_000_000_000) as u64;
    let sdm_enabled = sdm_seconds > 0;
    let sdm_duration = js_go_duration_string(sdm_seconds * 1_000_000_000);
    let expired: Vec<u64> = stream
        .messages
        .values()
        .filter(|message| {
            let ttl = js_message_ttl(message.headers.as_deref()).unwrap_or(0);
            if ttl < 0 {
                // Upstream `expireMsgs` treats a valid negative TTL as
                // "never expire", including bypassing the stream MaxAge.
                return false;
            }
            let elapsed = message.published_at.elapsed();
            if allow_msg_ttl && ttl > 0 && elapsed >= Duration::from_secs(ttl as u64) {
                return true;
            }
            max_age.is_some_and(|max_age| elapsed >= max_age)
        })
        .map(|message| message.seq)
        .collect();
    if expired.is_empty() {
        return Vec::new();
    }
    let mut markers = Vec::new();
    for seq in expired {
        let Some(removed) = stream.messages.remove(&seq) else {
            continue;
        };
        js_terminate_pending_for_removed_message(stream, seq, &removed.subject);
        if !sdm_enabled || js_is_subject_delete_marker(removed.headers.as_deref()) {
            continue;
        }
        // Upstream `handleRemovalOrSdm` only proposes a marker when the
        // expiring message is the last remaining message for its subject.
        // The marker itself carries Nats-TTL and Nats-Rollup: sub, and when
        // it later expires it is a marker so no further marker is created.
        let still_present = stream
            .messages
            .values()
            .any(|message| message.subject == removed.subject);
        if still_present {
            continue;
        }
        let marker_seq = stream.next_seq;
        stream.next_seq = stream.next_seq.saturating_add(1);
        let time = js_now();
        let headers = format!(
            "NATS/1.0\r\nNats-Marker-Reason: MaxAge\r\nNats-TTL: {sdm_duration}\r\nNats-Rollup: sub\r\n\r\n"
        )
        .into_bytes();
        stream.messages.insert(
            marker_seq,
            JsMessage {
                subject: removed.subject.clone(),
                seq: marker_seq,
                data: Vec::new(),
                headers: Some(headers),
                time: time.clone(),
                published_at: tokio::time::Instant::now(),
            },
        );
        stream.last_seq = marker_seq;
        stream.last_ts = Some(time);
        // The marker carries Nats-Rollup: sub. Upstream stores it first and
        // then purges the subject keeping the new marker, which drives
        // consumer.purge for every matching consumer.
        if let Some((first_seq, first_message)) = stream.messages.iter().next() {
            stream.first_seq = *first_seq;
            stream.first_ts = Some(first_message.time.clone());
        }
        js_purge_stream_consumers(stream, &removed.subject);
        markers.push(removed.subject);
    }
    if stream.messages.is_empty() {
        stream.first_seq = stream.last_seq.saturating_add(1);
        stream.first_ts = None;
    } else if let Some((first_seq, first_message)) = stream.messages.iter().next() {
        stream.first_seq = *first_seq;
        stream.first_ts = Some(first_message.time.clone());
    }
    markers
}

/// Remove every line for `key` from a NATS/1.0 header block, matching upstream
/// `removeHeaderIfPresent` (nil when only the empty block remains).
fn js_remove_header(headers: Option<&[u8]>, key: &str) -> Option<Vec<u8>> {
    let mut filtered = headers?.to_vec();
    loop {
        let Some(start) = header_key_index(&filtered, key.as_bytes()) else {
            return Some(filtered);
        };
        let Some(end) = filtered[start..]
            .windows(2)
            .position(|window| window == b"\r\n")
        else {
            return Some(filtered);
        };
        filtered.drain(start..start + end + 2);
        if filtered.len() <= b"NATS/1.0\r\n\r\n".len() {
            return None;
        }
    }
}

/// Append (or create) one header field exactly like upstream `genHeader`.
fn js_set_header(headers: Option<&[u8]>, key: &str, value: &str) -> Vec<u8> {
    let mut output = Vec::new();
    match headers {
        Some(headers) if headers.len() > 2 => {
            output.extend_from_slice(&headers[..headers.len() - 2]);
        }
        _ => output.extend_from_slice(b"NATS/1.0\r\n"),
    }
    output.extend_from_slice(format!("{key}: {value}\r\n\r\n").as_bytes());
    output
}

fn js_canonicalize_stream_source_time(source: &mut serde_json::Map<String, Value>) {
    let opt_start_time = source
        .get("opt_start_time")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if let Some(opt_start_time) = opt_start_time
        && let Ok(deadline) = time::OffsetDateTime::parse(
            &opt_start_time,
            &time::format_description::well_known::Rfc3339,
        )
        && let Ok(canonical) = deadline.format(&time::format_description::well_known::Rfc3339)
    {
        source.insert("opt_start_time".into(), Value::String(canonical));
    }
}

fn js_normalize_stream_source_times(config: &mut serde_json::Map<String, Value>) {
    if let Some(mirror) = config.get_mut("mirror").and_then(Value::as_object_mut) {
        js_canonicalize_stream_source_time(mirror);
    }
    if let Some(sources) = config.get_mut("sources").and_then(Value::as_array_mut) {
        for source in sources {
            if let Some(source) = source.as_object_mut() {
                js_canonicalize_stream_source_time(source);
            }
        }
    }
}

fn js_required_api_level(config: &serde_json::Map<String, Value>) -> &'static str {
    let enabled = |key: &str| config.get(key).and_then(Value::as_bool).unwrap_or(false);
    if enabled("allow_batched") {
        return "4";
    }
    if enabled("allow_msg_counter")
        || enabled("allow_atomic")
        || enabled("allow_msg_schedules")
        || config.get("persist_mode").and_then(Value::as_str) == Some("async")
    {
        return "2";
    }
    if enabled("allow_msg_ttl")
        || config
            .get("subject_delete_marker_ttl")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            > 0
    {
        return "1";
    }
    "0"
}

fn js_error(kind: &str, code: i64, err_code: i64, description: &str) -> Vec<u8> {
    serde_json::json!({
        "type": format!("io.nats.jetstream.api.v1.{kind}"),
        "error": {"code": code, "err_code": err_code, "description": description},
    })
    .to_string()
    .into_bytes()
}

fn js_state(stream: &JsStream) -> Value {
    let storage = stream
        .config
        .get("storage")
        .and_then(Value::as_str)
        .unwrap_or("memory");
    let bytes: u64 = stream
        .messages
        .values()
        .map(|message| {
            js_storage_record_size(
                storage,
                &message.subject,
                message.headers.as_deref(),
                &message.data,
            )
        })
        .sum();
    let mut state = serde_json::json!({
        "messages": stream.messages.len(),
        "bytes": bytes,
        "first_seq": stream.first_seq,
        "first_ts": stream.first_ts.clone().unwrap_or_else(|| "0001-01-01T00:00:00Z".to_owned()),
        "last_seq": stream.last_seq,
        "last_ts": stream.last_ts.clone().unwrap_or_else(|| "0001-01-01T00:00:00Z".to_owned()),
        "consumer_count": stream.consumers.len(),
    });
    let mut subjects = std::collections::HashSet::new();
    for message in stream.messages.values() {
        subjects.insert(message.subject.as_str());
    }
    if !subjects.is_empty() {
        state["num_subjects"] = serde_json::json!(subjects.len());
    }
    let num_deleted = if stream.last_seq >= stream.first_seq && stream.first_seq > 0 {
        (stream.last_seq - stream.first_seq + 1).saturating_sub(stream.messages.len() as u64)
    } else {
        0
    };
    if num_deleted > 0 {
        state["num_deleted"] = serde_json::json!(num_deleted);
    }
    state
}

fn js_reserved_bytes(streams: &HashMap<String, JsStream>) -> (u64, u64) {
    let mut memory = 0u64;
    let mut storage = 0u64;
    for stream in streams.values() {
        let max_bytes = stream
            .config
            .get("max_bytes")
            .and_then(Value::as_i64)
            .unwrap_or(-1);
        if max_bytes <= 0 {
            continue;
        }
        match stream
            .config
            .get("storage")
            .and_then(Value::as_str)
            .unwrap_or("memory")
        {
            "memory" => memory = memory.saturating_add(max_bytes as u64),
            "file" => storage = storage.saturating_add(max_bytes as u64),
            _ => {}
        }
    }
    (memory, storage)
}

fn js_validate_stream_server_limits(
    kind: &str,
    config: &serde_json::Map<String, Value>,
    streams: &HashMap<String, JsStream>,
    replaced: Option<&str>,
    shared: &ServerShared,
) -> Result<(), Vec<u8>> {
    let storage = config
        .get("storage")
        .and_then(Value::as_str)
        .unwrap_or("file");
    let (limit, code, description) = match storage {
        "memory" => (
            shared.config.jetstream_max_memory,
            10028,
            "insufficient memory resources available",
        ),
        "file" => (
            shared.config.jetstream_max_storage,
            10047,
            "insufficient storage resources available",
        ),
        _ => return Ok(()),
    };
    let Some(limit) = limit.filter(|limit| *limit >= 0) else {
        return Ok(());
    };
    let limit = limit as u64;
    let (reserved_memory, reserved_storage) = js_reserved_bytes(streams);
    let current = if storage == "memory" {
        reserved_memory
    } else {
        reserved_storage
    };
    let new_max_bytes = config
        .get("max_bytes")
        .and_then(Value::as_i64)
        .unwrap_or(-1);
    let add_bytes = match replaced {
        Some(name) => {
            let old_max_bytes = streams
                .get(name)
                .and_then(|stream| stream.config.get("max_bytes"))
                .and_then(Value::as_i64)
                .unwrap_or(-1);
            (new_max_bytes.max(0) as u64).saturating_sub(old_max_bytes.max(0) as u64)
        }
        None if new_max_bytes < 0 => 1,
        None => new_max_bytes as u64,
    };
    if current.saturating_add(add_bytes) > limit {
        return Err(js_error(kind, 500, code, description));
    }
    Ok(())
}

/// `JSz`'s `optCfg` stream_detail reports the desired config: server-generated
/// `_nats.level` and `_nats.ver` metadata is stripped, while the stored
/// `_nats.req.level` and any user metadata remain. The create/info API response
/// itself keeps the full config with all three generated metadata fields.
fn jsz_target_stream_config(config: &Value) -> Value {
    let mut projected = config.clone();
    if let Some(object) = projected.as_object_mut() {
        if let Some(metadata) = object.get("metadata").and_then(Value::as_object) {
            let filtered: serde_json::Map<String, Value> = metadata
                .iter()
                .filter(|(key, _)| !key.starts_with("_nats.") || key.as_str() == "_nats.req.level")
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            object.insert("metadata".to_owned(), Value::Object(filtered));
        }
    }
    projected
}

fn js_decode_stream_config_request(payload: &[u8], strict: bool) -> Result<Value, Vec<u8>> {
    js_decode_stream_config_request_for_kind("stream_create_response", payload, strict)
}

fn js_decode_stream_config_request_for_kind(
    kind: &str,
    payload: &[u8],
    strict: bool,
) -> Result<Value, Vec<u8>> {
    if payload.is_empty() {
        return Ok(serde_json::json!({}));
    }
    match serde_json::from_slice::<Value>(payload) {
        Ok(Value::Null) => Ok(serde_json::json!({})),
        Ok(Value::Object(map)) => {
            let mut canonical = serde_json::Map::new();
            for (key, value) in map {
                if let Some(field) = js_stream_config_top_field(&key) {
                    canonical.insert(field.to_owned(), value);
                }
            }
            js_canonicalize_stream_config_nested(&mut canonical);
            Ok(Value::Object(canonical))
        }
        Ok(other) => Err(js_error(
            kind,
            400,
            10025,
            &format!(
                "invalid JSON: json: cannot unmarshal {} into Go value of type server.StreamConfigRequest",
                js_json_go_kind(&other)
            ),
        )),
        Err(error) => {
            let detail = if strict && error.is_eof() {
                "unexpected EOF".to_owned()
            } else {
                let mut detail = js_go_json_syntax_error_detail(payload, &error)
                    .unwrap_or_else(|| "invalid JSON".to_owned());
                if strict {
                    if let Some(offset) = js_json_error_offset(payload, &error) {
                        if detail.ends_with("after top-level value") {
                            let invalid = js_json_error_byte(payload, &error)
                                .map(js_go_invalid_character)
                                .unwrap_or_else(|| "unknown".to_owned());
                            detail = format!(
                                "invalid character {invalid} looking for beginning of value at offset {offset}"
                            );
                        } else if detail.starts_with("invalid character") {
                            detail = format!("{detail} at offset {offset}");
                        }
                    }
                }
                detail
            };
            Err(js_error(
                kind,
                400,
                10025,
                &format!("invalid JSON: {detail}"),
            ))
        }
    }
}

fn js_stream_config_top_field(key: &str) -> Option<&'static str> {
    const TOP: [&str; 39] = [
        "name",
        "description",
        "subjects",
        "retention",
        "max_consumers",
        "max_msgs",
        "max_bytes",
        "max_age",
        "max_msgs_per_subject",
        "max_msg_size",
        "discard",
        "storage",
        "num_replicas",
        "no_ack",
        "duplicate_window",
        "placement",
        "mirror",
        "sources",
        "compression",
        "first_seq",
        "subject_transform",
        "republish",
        "allow_direct",
        "mirror_direct",
        "discard_new_per_subject",
        "sealed",
        "deny_delete",
        "deny_purge",
        "allow_rollup_hdrs",
        "consumer_limits",
        "allow_msg_ttl",
        "subject_delete_marker_ttl",
        "allow_msg_counter",
        "allow_atomic",
        "allow_msg_schedules",
        "persist_mode",
        "allow_batched",
        "metadata",
        "pedantic",
    ];
    TOP.iter()
        .copied()
        .find(|allowed| key.eq_ignore_ascii_case(allowed))
}

fn js_stream_config_top_field_allowed(key: &str) -> bool {
    js_stream_config_top_field(key).is_some()
}

fn js_stream_config_field_display(
    raw_request: Option<&JsOrderedJsonObject>,
    field: &str,
) -> String {
    raw_request
        .and_then(|ordered| {
            ordered
                .0
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(field))
                .map(|(key, _)| key.clone())
        })
        .unwrap_or_else(|| field.to_owned())
}

fn js_stream_config_field_path_display(
    raw_request: Option<&JsOrderedJsonObject>,
    path: &[&str],
) -> String {
    let fallback = path.join(".");
    let Some(raw_request) = raw_request else {
        return fallback;
    };
    let Some((first, rest)) = path.split_first() else {
        return fallback;
    };
    let Some((top_key, top_raw)) = raw_request
        .0
        .iter()
        .rev()
        .find(|(name, _)| name.eq_ignore_ascii_case(first))
    else {
        return fallback;
    };
    let mut display = vec![top_key.clone()];
    let Ok(mut current) = serde_json::from_str::<Value>(top_raw.get()) else {
        return fallback;
    };
    for segment in rest {
        match current {
            Value::Object(map) => {
                let Some((key, value)) = map
                    .iter()
                    .find(|(key, _)| key.eq_ignore_ascii_case(segment))
                else {
                    return fallback;
                };
                display.push(key.clone());
                current = value.clone();
            }
            Value::Array(items) => {
                let Ok(index) = segment.parse::<usize>() else {
                    return fallback;
                };
                let Some(value) = items.get(index) else {
                    return fallback;
                };
                display.push(index.to_string());
                current = value.clone();
            }
            _ => return fallback,
        }
    }
    display.join(".")
}

fn js_canonicalize_ascii_keys(map: &mut serde_json::Map<String, Value>, allowed: &[&'static str]) {
    let original = std::mem::take(map);
    for (key, value) in original {
        let canonical = allowed
            .iter()
            .copied()
            .find(|field| key.eq_ignore_ascii_case(field))
            .map(str::to_owned);
        if let Some(canonical) = canonical {
            map.insert(canonical, value);
        }
    }
}

fn js_canonicalize_stream_source(source: &mut serde_json::Map<String, Value>) {
    js_canonicalize_ascii_keys(
        source,
        &[
            "name",
            "opt_start_seq",
            "opt_start_time",
            "filter_subject",
            "subject_transforms",
            "external",
            "consumer",
        ],
    );
    if let Some(transforms) = source
        .get_mut("subject_transforms")
        .and_then(Value::as_array_mut)
    {
        for transform in transforms {
            if let Some(transform) = transform.as_object_mut() {
                js_canonicalize_ascii_keys(transform, &["src", "dest"]);
            }
        }
    }
    if let Some(external) = source.get_mut("external").and_then(Value::as_object_mut) {
        js_canonicalize_ascii_keys(external, &["api", "deliver"]);
    }
    if let Some(consumer) = source.get_mut("consumer").and_then(Value::as_object_mut) {
        js_canonicalize_ascii_keys(consumer, &["name", "deliver_subject"]);
    }
}

fn js_canonicalize_stream_config_nested(config: &mut serde_json::Map<String, Value>) {
    if let Some(placement) = config.get_mut("placement").and_then(Value::as_object_mut) {
        js_canonicalize_ascii_keys(placement, &["cluster", "tags", "preferred"]);
    }
    if let Some(transform) = config
        .get_mut("subject_transform")
        .and_then(Value::as_object_mut)
    {
        js_canonicalize_ascii_keys(transform, &["src", "dest"]);
    }
    if let Some(republish) = config.get_mut("republish").and_then(Value::as_object_mut) {
        js_canonicalize_ascii_keys(republish, &["src", "dest", "headers_only"]);
    }
    if let Some(limits) = config
        .get_mut("consumer_limits")
        .and_then(Value::as_object_mut)
    {
        js_canonicalize_ascii_keys(limits, &["inactive_threshold", "max_ack_pending"]);
    }
    if let Some(mirror) = config.get_mut("mirror").and_then(Value::as_object_mut) {
        js_canonicalize_stream_source(mirror);
    }
    if let Some(sources) = config.get_mut("sources").and_then(Value::as_array_mut) {
        for source in sources {
            if let Some(source) = source.as_object_mut() {
                js_canonicalize_stream_source(source);
            }
        }
    }
}

fn js_stream_create_unknown_field(payload: &[u8]) -> Option<String> {
    const TOP: [&str; 39] = [
        "name",
        "description",
        "subjects",
        "retention",
        "max_consumers",
        "max_msgs",
        "max_bytes",
        "max_age",
        "max_msgs_per_subject",
        "max_msg_size",
        "discard",
        "storage",
        "num_replicas",
        "no_ack",
        "duplicate_window",
        "placement",
        "mirror",
        "sources",
        "compression",
        "first_seq",
        "subject_transform",
        "republish",
        "allow_direct",
        "mirror_direct",
        "discard_new_per_subject",
        "sealed",
        "deny_delete",
        "deny_purge",
        "allow_rollup_hdrs",
        "consumer_limits",
        "allow_msg_ttl",
        "subject_delete_marker_ttl",
        "allow_msg_counter",
        "allow_atomic",
        "allow_msg_schedules",
        "persist_mode",
        "allow_batched",
        "metadata",
        "pedantic",
    ];
    let ordered = serde_json::from_slice::<JsOrderedJsonObject>(payload).ok()?;
    if let Some(key) = ordered
        .0
        .iter()
        .map(|(key, _)| key)
        .find(|key| !TOP.iter().any(|allowed| key.eq_ignore_ascii_case(allowed)))
    {
        return Some(key.clone());
    }
    const CONSUMER_LIMITS: [&str; 2] = ["inactive_threshold", "max_ack_pending"];
    if let Some((_, limits_raw)) = ordered
        .0
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("consumer_limits"))
    {
        if let Ok(Value::Object(limits)) = serde_json::from_str::<Value>(limits_raw.get()) {
            if let Some(key) = limits.keys().find(|key| {
                !CONSUMER_LIMITS
                    .iter()
                    .any(|allowed| key.eq_ignore_ascii_case(allowed))
            }) {
                return Some(key.clone());
            }
        }
    }
    const PLACEMENT: [&str; 3] = ["cluster", "tags", "preferred"];
    if let Some((_, placement_raw)) = ordered
        .0
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("placement"))
    {
        if let Ok(Value::Object(placement)) = serde_json::from_str::<Value>(placement_raw.get()) {
            if let Some(key) = placement.keys().find(|key| {
                !PLACEMENT
                    .iter()
                    .any(|allowed| key.eq_ignore_ascii_case(allowed))
            }) {
                return Some(key.clone());
            }
        }
    }
    const SUBJECT_TRANSFORM: [&str; 2] = ["src", "dest"];
    if let Some((_, transform_raw)) = ordered
        .0
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("subject_transform"))
    {
        if let Ok(Value::Object(transform)) = serde_json::from_str::<Value>(transform_raw.get()) {
            if let Some(key) = transform.keys().find(|key| {
                !SUBJECT_TRANSFORM
                    .iter()
                    .any(|allowed| key.eq_ignore_ascii_case(allowed))
            }) {
                return Some(key.clone());
            }
        }
    }
    const REPUBLISH: [&str; 3] = ["src", "dest", "headers_only"];
    if let Some((_, republish_raw)) = ordered
        .0
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("republish"))
    {
        if let Ok(Value::Object(republish)) = serde_json::from_str::<Value>(republish_raw.get()) {
            if let Some(key) = republish.keys().find(|key| {
                !REPUBLISH
                    .iter()
                    .any(|allowed| key.eq_ignore_ascii_case(allowed))
            }) {
                return Some(key.clone());
            }
        }
    }
    if let Some((_, mirror_raw)) = ordered
        .0
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("mirror"))
    {
        if let Ok(mirror) = serde_json::from_str::<Value>(mirror_raw.get()) {
            if let Some(key) = js_stream_source_unknown_field(&mirror) {
                return Some(key);
            }
        }
    }
    if let Some((_, sources_raw)) = ordered
        .0
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("sources"))
    {
        if let Ok(Value::Array(items)) = serde_json::from_str::<Value>(sources_raw.get()) {
            for item in items {
                if let Some(key) = js_stream_source_unknown_field(&item) {
                    return Some(key);
                }
            }
        }
    }
    None
}

fn js_stream_source_unknown_field(source: &Value) -> Option<String> {
    let Value::Object(source) = source else {
        return None;
    };
    const SOURCE: [&str; 7] = [
        "name",
        "opt_start_seq",
        "opt_start_time",
        "filter_subject",
        "subject_transforms",
        "external",
        "consumer",
    ];
    if let Some(key) = source.keys().find(|key| {
        !SOURCE
            .iter()
            .any(|allowed| key.eq_ignore_ascii_case(allowed))
    }) {
        return Some(key.clone());
    }
    const TRANSFORM: [&str; 2] = ["src", "dest"];
    if let Some(Value::Array(items)) = source
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("subject_transforms"))
        .map(|(_, value)| value)
    {
        for item in items {
            if let Value::Object(transform) = item {
                if let Some(key) = transform.keys().find(|key| {
                    !TRANSFORM
                        .iter()
                        .any(|allowed| key.eq_ignore_ascii_case(allowed))
                }) {
                    return Some(key.clone());
                }
            }
        }
    }
    const EXTERNAL: [&str; 2] = ["api", "deliver"];
    if let Some(Value::Object(external)) = source
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("external"))
        .map(|(_, value)| value)
    {
        if let Some(key) = external.keys().find(|key| {
            !EXTERNAL
                .iter()
                .any(|allowed| key.eq_ignore_ascii_case(allowed))
        }) {
            return Some(key.clone());
        }
    }
    const CONSUMER: [&str; 2] = ["name", "deliver_subject"];
    if let Some(Value::Object(consumer)) = source
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("consumer"))
        .map(|(_, value)| value)
    {
        if let Some(key) = consumer.keys().find(|key| {
            !CONSUMER
                .iter()
                .any(|allowed| key.eq_ignore_ascii_case(allowed))
        }) {
            return Some(key.clone());
        }
    }
    None
}

fn js_stream_source_type_error(
    kind: &str,
    path: &str,
    field: &str,
    go_type: &str,
    value: &Value,
    number_literal: bool,
) -> Vec<u8> {
    let described = if number_literal && value.is_number() {
        format!("number {value}")
    } else {
        js_json_go_kind(value).to_owned()
    };
    js_error(
        kind,
        400,
        10025,
        &format!(
            "invalid JSON: json: cannot unmarshal {described} into Go struct field StreamConfigRequest.{path}.{field} of type {go_type}"
        ),
    )
}

fn js_validate_stream_source_fields(
    kind: &str,
    path: &str,
    source: &mut serde_json::Map<String, Value>,
) -> Result<(), Vec<u8>> {
    for field in ["name", "filter_subject"] {
        if let Some(value) = source.get(field) {
            if !value.is_null() && !value.is_string() {
                return Err(js_stream_source_type_error(
                    kind, path, field, "string", value, false,
                ));
            }
        }
    }
    if let Some(value) = source.get("opt_start_seq") {
        if !value.is_null() && value.as_u64().is_none() {
            return Err(js_stream_source_type_error(
                kind,
                path,
                "opt_start_seq",
                "uint64",
                value,
                true,
            ));
        }
    }
    if let Some(value) = source.get("opt_start_time") {
        if !value.is_null() {
            match value {
                Value::String(text) => {
                    if let Some(error) = js_go_rfc3339_parse_error(text) {
                        return Err(js_error(
                            kind,
                            400,
                            10025,
                            &format!("invalid JSON: {error}"),
                        ));
                    }
                }
                other => {
                    return Err(js_stream_source_type_error(
                        kind,
                        path,
                        "opt_start_time",
                        "time.Time",
                        other,
                        false,
                    ));
                }
            }
        }
    }
    if let Some(transforms) = source.get_mut("subject_transforms") {
        if !transforms.is_null() {
            let Value::Array(items) = transforms else {
                return Err(js_stream_source_type_error(
                    kind,
                    path,
                    "subject_transforms",
                    "[]server.SubjectTransformConfig",
                    transforms,
                    false,
                ));
            };
            for (index, item) in items.iter_mut().enumerate() {
                if item.is_null() {
                    *item = serde_json::json!({"src": "", "dest": ""});
                }
                let Value::Object(transform) = item else {
                    return Err(js_error(
                        kind,
                        400,
                        10025,
                        &format!(
                            "invalid JSON: json: cannot unmarshal {} into StreamConfigRequest.{path}.subject_transforms.{index} of type server.SubjectTransformConfig",
                            js_json_go_kind(item)
                        ),
                    ));
                };
                for field in ["src", "dest"] {
                    if let Some(value) = transform.get(field) {
                        if !value.is_null() && !value.is_string() {
                            return Err(js_stream_source_type_error(
                                kind,
                                &format!("{path}.subject_transforms.{index}"),
                                field,
                                "string",
                                value,
                                false,
                            ));
                        }
                    }
                }
                for field in ["src", "dest"] {
                    if !transform.contains_key(field)
                        || transform.get(field).is_some_and(Value::is_null)
                    {
                        transform.insert(field.to_owned(), Value::String(String::new()));
                    }
                }
            }
        }
    }
    if let Some(external) = source.get_mut("external") {
        if !external.is_null() {
            let Value::Object(map) = external else {
                return Err(js_stream_source_type_error(
                    kind,
                    path,
                    "external",
                    "server.ExternalStream",
                    external,
                    false,
                ));
            };
            for field in ["api", "deliver"] {
                if let Some(value) = map.get(field) {
                    if !value.is_null() && !value.is_string() {
                        return Err(js_stream_source_type_error(
                            kind,
                            &format!("{path}.external"),
                            field,
                            "string",
                            value,
                            false,
                        ));
                    }
                }
            }
            for field in ["api", "deliver"] {
                if !map.contains_key(field) || map.get(field).is_some_and(Value::is_null) {
                    map.insert(field.to_owned(), Value::String(String::new()));
                }
            }
        }
    }
    if let Some(consumer) = source.get_mut("consumer") {
        if !consumer.is_null() {
            let Value::Object(map) = consumer else {
                return Err(js_stream_source_type_error(
                    kind,
                    path,
                    "consumer",
                    "server.StreamConsumerSource",
                    consumer,
                    false,
                ));
            };
            for field in ["name", "deliver_subject"] {
                if let Some(value) = map.get(field) {
                    if !value.is_null() && !value.is_string() {
                        return Err(js_stream_source_type_error(
                            kind,
                            &format!("{path}.consumer"),
                            field,
                            "string",
                            value,
                            false,
                        ));
                    }
                }
            }
            for field in ["name", "deliver_subject"] {
                if map.get(field).is_some_and(Value::is_null) {
                    map.remove(field);
                }
            }
        }
    }
    for field in [
        "opt_start_seq",
        "opt_start_time",
        "subject_transforms",
        "external",
        "consumer",
    ] {
        if source.get(field).is_some_and(Value::is_null) {
            source.remove(field);
        }
    }
    if !source.contains_key("name") || source.get("name").is_some_and(Value::is_null) {
        source.insert("name".to_owned(), Value::String(String::new()));
    }
    if source.get("filter_subject").is_some_and(Value::is_null) {
        source.remove("filter_subject");
    }
    Ok(())
}

fn js_validate_stream_create_config_fields(
    kind: &str,
    config: &mut serde_json::Map<String, Value>,
    raw_request: Option<&JsOrderedJsonObject>,
) -> Result<(), Vec<u8>> {
    let raw_value = |field: &str| -> Option<String> {
        raw_request
            .and_then(|ordered| js_ordered_raw_value(&ordered.0, field))
            .map(str::to_owned)
    };
    let subjects_display = js_stream_config_field_display(raw_request, "subjects");
    if let Some(subjects) = config.get("subjects") {
        if !subjects.is_null() {
            let Value::Array(items) = subjects else {
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!(
                        "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.{subjects_display} of type []string",
                        js_json_go_kind(subjects)
                    ),
                ));
            };
            for (index, item) in items.iter().enumerate() {
                if item.is_null() || item.is_string() {
                    continue;
                }
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!(
                        "invalid JSON: json: cannot unmarshal {} into StreamConfigRequest.{subjects_display}.{index} of type string",
                        js_json_go_kind(item)
                    ),
                ));
            }
        }
    }
    if let Some(value) = config.get("retention") {
        let raw = raw_value("retention")
            .unwrap_or_else(|| serde_json::to_string(value).unwrap_or_default());
        if !matches!(
            raw.as_str(),
            r#""limits""# | r#""interest""# | r#""workqueue""#
        ) {
            let quoted = format!("{raw:?}");
            return Err(js_error(
                kind,
                400,
                10025,
                &format!("invalid JSON: can not unmarshal {quoted}"),
            ));
        }
    }
    if let Some(value) = config.get("storage") {
        let raw = raw_value("storage")
            .unwrap_or_else(|| serde_json::to_string(value).unwrap_or_default());
        if !matches!(raw.as_str(), r#""file""# | r#""memory""#) {
            let quoted = format!("{raw:?}");
            return Err(js_error(
                kind,
                400,
                10025,
                &format!("invalid JSON: can not unmarshal {quoted}"),
            ));
        }
    }
    if let Some(value) = config.get("discard") {
        let raw = raw_value("discard")
            .unwrap_or_else(|| serde_json::to_string(value).unwrap_or_default());
        let lower = raw.to_lowercase();
        let canonical = if lower == r#""old""# {
            "old"
        } else if lower == r#""new""# {
            "new"
        } else {
            let quoted = format!("{raw:?}");
            return Err(js_error(
                kind,
                400,
                10025,
                &format!("invalid JSON: can not unmarshal {quoted}"),
            ));
        };
        config.insert("discard".to_owned(), Value::String(canonical.to_owned()));
    }
    if let Some(value) = config.get("compression") {
        match value {
            Value::String(text) => {
                if !matches!(text.as_str(), "s2" | "none") {
                    return Err(js_error(
                        kind,
                        400,
                        10025,
                        "invalid JSON: unknown compression algorithm",
                    ));
                }
            }
            Value::Null => {
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    "invalid JSON: unknown compression algorithm",
                ));
            }
            other => {
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!(
                        "invalid JSON: json: cannot unmarshal {} into Go value of type string",
                        js_json_go_kind(other)
                    ),
                ));
            }
        }
    }
    if let Some(value) = config.get("persist_mode") {
        let raw = raw_value("persist_mode")
            .unwrap_or_else(|| serde_json::to_string(value).unwrap_or_default());
        if !matches!(raw.as_str(), r#""default""# | r#""""# | r#""async""#) {
            let quoted = format!("{raw:?}");
            return Err(js_error(
                kind,
                400,
                10025,
                &format!("invalid JSON: can not unmarshal {quoted}"),
            ));
        }
        if raw.as_str() != r#""async""# {
            config.remove("persist_mode");
        }
    }
    // Go encoding/json decodes a JSON null into a scalar field as a no-op,
    // leaving the zero value. Drop null keys so the defaulting below
    // reproduces the upstream zero-value defaults. Other mismatched scalar
    // kinds fail with Go's UnmarshalTypeError wording; numeric overflow or
    // fractional conversions include the original number literal.
    let scalar_fields = [
        ("description", "string"),
        ("max_consumers", "int"),
        ("max_msgs", "int64"),
        ("max_bytes", "int64"),
        ("max_age", "time.Duration"),
        ("max_msgs_per_subject", "int64"),
        ("max_msg_size", "int32"),
        ("num_replicas", "int"),
        ("no_ack", "bool"),
        ("duplicate_window", "time.Duration"),
        ("first_seq", "uint64"),
        ("allow_direct", "bool"),
        ("mirror_direct", "bool"),
        ("discard_new_per_subject", "bool"),
        ("sealed", "bool"),
        ("deny_delete", "bool"),
        ("deny_purge", "bool"),
        ("allow_rollup_hdrs", "bool"),
        ("allow_msg_ttl", "bool"),
        ("subject_delete_marker_ttl", "time.Duration"),
        ("allow_msg_counter", "bool"),
        ("allow_atomic", "bool"),
        ("allow_msg_schedules", "bool"),
        ("allow_batched", "bool"),
    ];
    for (field, go_type) in scalar_fields {
        let Some(value) = config.get(field) else {
            continue;
        };
        if value.is_null() {
            config.remove(field);
            continue;
        }
        let (accepted, json_kind) = match (go_type, value) {
            ("string", Value::String(_)) => (true, ""),
            ("bool", Value::Bool(_)) => (true, ""),
            ("int" | "int64" | "time.Duration", Value::Number(number)) => {
                (number.is_i64(), "number")
            }
            ("int32", Value::Number(number)) => (
                number
                    .as_i64()
                    .is_some_and(|numeric| i32::try_from(numeric).is_ok()),
                "number",
            ),
            ("uint64", Value::Number(number)) => (number.is_u64(), "number"),
            _ => (false, js_json_go_kind(value)),
        };
        if accepted {
            continue;
        }
        let numeric_target = matches!(
            go_type,
            "int" | "int64" | "int32" | "uint64" | "time.Duration"
        ) && value.is_number();
        let what = if numeric_target {
            format!(
                "number {}",
                raw_value(field).unwrap_or_else(|| value.to_string())
            )
        } else {
            json_kind.to_owned()
        };
        let display_field = js_stream_config_field_display(raw_request, field);
        return Err(js_error(
            kind,
            400,
            10025,
            &format!(
                "invalid JSON: json: cannot unmarshal {what} into Go struct field StreamConfigRequest.{display_field} of type {go_type}"
            ),
        ));
    }
    if let Some(metadata) = config.get_mut("metadata") {
        match metadata {
            Value::Null => {}
            Value::Object(map) => {
                for (key, element) in map.iter_mut() {
                    match element {
                        Value::String(_) => {}
                        Value::Null => *element = Value::String(String::new()),
                        other => {
                            let path = js_stream_config_field_path_display(
                                raw_request,
                                &["metadata", key.as_str()],
                            );
                            return Err(js_error(
                                kind,
                                400,
                                10025,
                                &format!(
                                    "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.{path} of type string",
                                    js_json_go_kind(other)
                                ),
                            ));
                        }
                    }
                }
            }
            other => {
                let path = js_stream_config_field_path_display(raw_request, &["metadata"]);
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!(
                        "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.{path} of type map[string]string",
                        js_json_go_kind(other)
                    ),
                ));
            }
        }
    }
    if let Some(limits) = config.get_mut("consumer_limits") {
        match limits {
            Value::Null => {}
            Value::Object(map) => {
                let unknown: Vec<String> = map
                    .keys()
                    .filter(|key| {
                        !key.eq_ignore_ascii_case("inactive_threshold")
                            && !key.eq_ignore_ascii_case("max_ack_pending")
                    })
                    .cloned()
                    .collect();
                for key in unknown {
                    map.remove(&key);
                }
                for (field, go_type) in [
                    ("inactive_threshold", "time.Duration"),
                    ("max_ack_pending", "int"),
                ] {
                    let Some(value) = map.get(field).cloned() else {
                        continue;
                    };
                    if value.is_null() {
                        map.remove(field);
                        continue;
                    }
                    if value.as_i64().is_none() {
                        let described = if value.is_number() {
                            format!(
                                "number {}",
                                serde_json::to_string(&value).unwrap_or_default()
                            )
                        } else {
                            js_json_go_kind(&value).to_owned()
                        };
                        let path = js_stream_config_field_path_display(
                            raw_request,
                            &["consumer_limits", field],
                        );
                        return Err(js_error(
                            kind,
                            400,
                            10025,
                            &format!(
                                "invalid JSON: json: cannot unmarshal {described} into Go struct field StreamConfigRequest.{path} of type {go_type}"
                            ),
                        ));
                    }
                    if value.as_i64() == Some(0) {
                        map.remove(field);
                    }
                }
            }
            other => {
                let path = js_stream_config_field_path_display(raw_request, &["consumer_limits"]);
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!(
                        "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.{path} of type server.StreamConsumerLimits",
                        js_json_go_kind(other)
                    ),
                ));
            }
        }
    }
    if let Some(placement) = config.get_mut("placement") {
        match placement {
            Value::Null => {}
            Value::Object(map) => {
                for field in ["cluster", "preferred"] {
                    if let Some(value) = map.get(field) {
                        if value.is_null() || value.is_string() {
                            continue;
                        }
                        let path =
                            js_stream_config_field_path_display(raw_request, &["placement", field]);
                        return Err(js_error(
                            kind,
                            400,
                            10025,
                            &format!(
                                "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.{path} of type string",
                                js_json_go_kind(value)
                            ),
                        ));
                    }
                }
                if let Some(tags) = map.get("tags") {
                    if !tags.is_null() {
                        let Value::Array(items) = tags else {
                            let path = js_stream_config_field_path_display(
                                raw_request,
                                &["placement", "tags"],
                            );
                            return Err(js_error(
                                kind,
                                400,
                                10025,
                                &format!(
                                    "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.{path} of type []string",
                                    js_json_go_kind(tags)
                                ),
                            ));
                        };
                        for (index, item) in items.iter().enumerate() {
                            if item.is_null() || item.is_string() {
                                continue;
                            }
                            let index_text = index.to_string();
                            let path = js_stream_config_field_path_display(
                                raw_request,
                                &["placement", "tags", index_text.as_str()],
                            );
                            return Err(js_error(
                                kind,
                                400,
                                10025,
                                &format!(
                                    "invalid JSON: json: cannot unmarshal {} into StreamConfigRequest.{path} of type string",
                                    js_json_go_kind(item)
                                ),
                            ));
                        }
                    }
                }
                if let Some(Value::Array(items)) = map.get_mut("tags") {
                    for item in items.iter_mut() {
                        if item.is_null() {
                            *item = Value::String(String::new());
                        }
                    }
                }
            }
            other => {
                let path = js_stream_config_field_path_display(raw_request, &["placement"]);
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!(
                        "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.{path} of type server.Placement",
                        js_json_go_kind(other)
                    ),
                ));
            }
        }
    }
    if let Some(transform) = config.get_mut("subject_transform") {
        match transform {
            Value::Null => {}
            Value::Object(map) => {
                for field in ["src", "dest"] {
                    if let Some(value) = map.get(field) {
                        if value.is_null() || value.is_string() {
                            continue;
                        }
                        let path = js_stream_config_field_path_display(
                            raw_request,
                            &["subject_transform", field],
                        );
                        return Err(js_error(
                            kind,
                            400,
                            10025,
                            &format!(
                                "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.{path} of type string",
                                js_json_go_kind(value)
                            ),
                        ));
                    }
                }
                for field in ["src", "dest"] {
                    if !map.contains_key(field) || map.get(field).is_some_and(Value::is_null) {
                        map.insert(field.to_owned(), Value::String(String::new()));
                    }
                }
            }
            other => {
                let path = js_stream_config_field_path_display(raw_request, &["subject_transform"]);
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!(
                        "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.{path} of type server.SubjectTransformConfig",
                        js_json_go_kind(other)
                    ),
                ));
            }
        }
    }
    if let Some(republish) = config.get_mut("republish") {
        match republish {
            Value::Null => {}
            Value::Object(map) => {
                for (field, go_type) in [
                    ("src", "string"),
                    ("dest", "string"),
                    ("headers_only", "bool"),
                ] {
                    if let Some(value) = map.get(field) {
                        if value.is_null() {
                            continue;
                        }
                        let accepted = match go_type {
                            "string" => value.is_string(),
                            "bool" => value.is_boolean(),
                            _ => false,
                        };
                        if accepted {
                            continue;
                        }
                        let path =
                            js_stream_config_field_path_display(raw_request, &["republish", field]);
                        return Err(js_error(
                            kind,
                            400,
                            10025,
                            &format!(
                                "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.{path} of type {go_type}",
                                js_json_go_kind(value)
                            ),
                        ));
                    }
                }
                if !map.contains_key("dest") || map.get("dest").is_some_and(Value::is_null) {
                    map.insert("dest".to_owned(), Value::String(String::new()));
                }
                if map.get("headers_only").is_some_and(Value::is_null) {
                    map.remove("headers_only");
                }
                if map.get("src").is_some_and(Value::is_null) {
                    map.remove("src");
                }
            }
            other => {
                let path = js_stream_config_field_path_display(raw_request, &["republish"]);
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!(
                        "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.{path} of type server.RePublish",
                        js_json_go_kind(other)
                    ),
                ));
            }
        }
    }
    if let Some(mirror) = config.get_mut("mirror") {
        match mirror {
            Value::Null => {}
            Value::Object(map) => js_validate_stream_source_fields(kind, "mirror", map)?,
            other => {
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!(
                        "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.mirror of type server.StreamSource",
                        js_json_go_kind(other)
                    ),
                ));
            }
        }
    }
    if let Some(sources) = config.get_mut("sources") {
        match sources {
            Value::Null => {}
            Value::Array(items) => {
                for (index, item) in items.iter_mut().enumerate() {
                    match item {
                        Value::Null => {}
                        Value::Object(map) => js_validate_stream_source_fields(
                            kind,
                            &format!("sources.{index}"),
                            map,
                        )?,
                        other => {
                            return Err(js_error(
                                kind,
                                400,
                                10025,
                                &format!(
                                    "invalid JSON: json: cannot unmarshal {} into StreamConfigRequest.sources.{index} of type server.StreamSource",
                                    js_json_go_kind(other)
                                ),
                            ));
                        }
                    }
                }
            }
            other => {
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!(
                        "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.sources of type []*server.StreamSource",
                        js_json_go_kind(other)
                    ),
                ));
            }
        }
    }
    Ok(())
}

fn js_is_valid_subject(subject: &str) -> bool {
    if subject.is_empty() {
        return false;
    }
    let mut full_wildcard = false;
    for token in subject.split('.') {
        if token.is_empty() || full_wildcard {
            return false;
        }
        if token.len() > 1 {
            if token.contains(['\t', '\n', '\x0c', '\r', ' ']) {
                return false;
            }
            continue;
        }
        match token.as_bytes()[0] {
            b'>' => full_wildcard = true,
            b' ' | b'\t' | b'\n' | b'\r' | 0x0c => return false,
            _ => {}
        }
    }
    true
}

fn js_subject_tokens(subject: &str) -> Vec<&str> {
    subject.split('.').collect()
}

fn js_subject_wildcards(tokens: &[&str]) -> (bool, bool) {
    let mut partial = false;
    let mut full = false;
    for token in tokens {
        if *token == "*" {
            partial = true;
        } else if *token == ">" {
            full = true;
        }
    }
    (partial, full)
}

fn js_subject_tokens_match(left: &str, right: &str) -> bool {
    if left.is_empty() || right.is_empty() {
        return false;
    }
    left == right || left == "*" || right == "*" || left == ">" || right == ">"
}

fn js_subject_is_subset_match_tokens(tokens: &[&str], test: &[&str]) -> bool {
    for (index, test_token) in test.iter().enumerate() {
        let Some(token) = tokens.get(index) else {
            return false;
        };
        if test_token.is_empty() {
            return false;
        }
        if *test_token == ">" {
            return true;
        }
        if token.is_empty() || *token == ">" {
            return false;
        }
        if *token == "*" {
            if *test_token != "*" {
                return false;
            }
            continue;
        }
        if *test_token != "*" && token != test_token {
            return false;
        }
    }
    tokens.len() == test.len()
}

fn js_subject_is_subset_match(subject: &str, test: &str) -> bool {
    js_subject_is_subset_match_tokens(&js_subject_tokens(subject), &js_subject_tokens(test))
}

fn js_subjects_collide(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    let left_tokens = js_subject_tokens(left);
    let right_tokens = js_subject_tokens(right);
    let (left_partial, left_full) = js_subject_wildcards(&left_tokens);
    let (right_partial, right_full) = js_subject_wildcards(&right_tokens);
    let left_literal = !(left_partial || left_full);
    let right_literal = !(right_partial || right_full);
    if left_literal && right_literal {
        return left == right;
    }
    if left_literal && !right_literal {
        return js_subject_is_subset_match_tokens(&left_tokens, &right_tokens);
    }
    if right_literal && !left_literal {
        return js_subject_is_subset_match_tokens(&right_tokens, &left_tokens);
    }
    if !left_full && !right_full && left_tokens.len() != right_tokens.len() {
        return false;
    }
    if left_tokens.len() != right_tokens.len()
        && ((left_tokens.len() < right_tokens.len() && !left_full)
            || (right_tokens.len() < left_tokens.len() && !right_full))
    {
        return false;
    }
    let stop = left_tokens.len().min(right_tokens.len());
    for index in 0..stop {
        if !js_subject_tokens_match(left_tokens[index], right_tokens[index]) {
            return false;
        }
    }
    true
}

fn js_subject_info(subject: &str) -> (bool, Vec<&str>, usize, bool) {
    if subject.is_empty() {
        return (false, Vec::new(), 0, false);
    }
    let mut npwcs = 0usize;
    let mut sfwc = false;
    let tokens: Vec<&str> = subject.split('.').collect();
    for token in &tokens {
        if token.is_empty() || sfwc {
            return (false, Vec::new(), 0, false);
        }
        if token.len() > 1 {
            continue;
        }
        match token.as_bytes()[0] {
            b'>' => sfwc = true,
            b'*' => npwcs += 1,
            _ => {}
        }
    }
    (true, tokens, npwcs, sfwc)
}

fn js_mapping_function_token(token: &str) -> bool {
    let bytes = token.as_bytes();
    let length = bytes.len();
    length > 4
        && bytes[0] == b'{'
        && bytes[1] == b'{'
        && bytes[length - 2] == b'}'
        && bytes[length - 1] == b'}'
}

fn js_mapping_whitespace(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\x0c' | b'\r')
}

fn js_mapping_function_args(token: &str, name: &str, insensitive: &[usize]) -> Option<String> {
    let bytes = token.as_bytes();
    let length = bytes.len();
    if length <= 4 || !js_mapping_function_token(token) {
        return None;
    }
    let mut end = length - 2;
    while end > 2 && js_mapping_whitespace(bytes[end - 1]) {
        end -= 1;
    }
    if end < 3 || bytes[end - 1] != b')' {
        return None;
    }
    let close = end - 1;
    let mut index = 2;
    while index < close && js_mapping_whitespace(bytes[index]) {
        index += 1;
    }
    let name_bytes = name.as_bytes();
    if index + name_bytes.len() > close {
        return None;
    }
    for (offset, expected) in name_bytes.iter().enumerate() {
        let actual = bytes[index + offset];
        if !actual.is_ascii() {
            return None;
        }
        let matches = if insensitive.contains(&offset) {
            actual.eq_ignore_ascii_case(expected)
        } else {
            actual == *expected
        };
        if !matches {
            return None;
        }
    }
    index += name_bytes.len();
    while index < close && js_mapping_whitespace(bytes[index]) {
        index += 1;
    }
    if index >= close || bytes[index] != b'(' {
        return None;
    }
    Some(token[index + 1..close].to_owned())
}

fn js_is_account_mapping_function(token: &str) -> bool {
    js_mapping_function_token(token)
        && [
            ("account-hash-import", &[0usize, 8, 15][..]),
            ("account-hash-leaf-remote", &[0usize, 8, 13, 18][..]),
            ("account-hash", &[0usize, 8][..]),
        ]
        .iter()
        .any(|(name, insensitive)| js_mapping_function_args(token, name, insensitive).is_some())
}

fn js_mapping_args(arguments: &str) -> Vec<String> {
    let bytes = arguments.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] == b',' {
            parts.push(arguments[start..index].to_owned());
            index += 1;
            while index < bytes.len() && js_mapping_whitespace(bytes[index]) {
                index += 1;
            }
            start = index;
        } else {
            index += 1;
        }
    }
    parts.push(arguments[start..].to_owned());
    parts
}

fn js_mapping_atoi(value: &str) -> Option<i64> {
    let trimmed = value.trim_matches(' ');
    if trimmed.is_empty() {
        return None;
    }
    trimmed.parse::<i64>().ok()
}

fn js_mapping_parse_i32(value: &str) -> Option<i32> {
    let trimmed = value.trim_matches(' ');
    if trimmed.is_empty() {
        return None;
    }
    trimmed.parse::<i32>().ok()
}

const JS_MAPPING_INVALID_TRANSFORM: &str = "invalid mapping destination: invalid transform";
const JS_MAPPING_WILDCARD_INDEX: &str = "invalid mapping destination: wildcard index out of range";
const JS_MAPPING_UNKNOWN_FUNCTION: &str = "invalid mapping destination: unknown function";
const JS_MAPPING_NOT_ENOUGH_ARGS: &str =
    "invalid mapping destination: not enough arguments passed to the function";
const JS_MAPPING_INVALID_ARG: &str =
    "invalid mapping destination: function argument is invalid or in the wrong format";
const JS_MAPPING_TOO_MANY_ARGS: &str =
    "invalid mapping destination: too many arguments passed to the function";
const JS_MAPPING_FUNCTION_NOT_AVAILABLE: &str =
    "invalid mapping destination: function is not available in this context";
const JS_MAPPING_BAD_SUBJECT: &str = "invalid subject";

fn js_mapping_error(message: &str, token: &str) -> String {
    if token.is_empty() {
        message.to_owned()
    } else {
        format!("{message} in {token}")
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JsMappingFunctionKind {
    NoTransform,
    Wildcard,
    Partition,
    SplitFromLeft,
    SplitFromRight,
    SliceFromLeft,
    SliceFromRight,
    Split,
    Left,
    Right,
    Random,
}

struct JsMappingFunction {
    kind: JsMappingFunctionKind,
    wildcard_indexes: Vec<i64>,
    int_arg: i64,
    string_arg: String,
}

const JS_MAPPING_INDEX_INT_FUNCTIONS: [(&str, &[usize], JsMappingFunctionKind); 6] = [
    (
        "splitfromleft",
        &[0, 5, 9],
        JsMappingFunctionKind::SplitFromLeft,
    ),
    (
        "splitfromright",
        &[0, 5, 9],
        JsMappingFunctionKind::SplitFromRight,
    ),
    (
        "slicefromleft",
        &[0, 5, 9],
        JsMappingFunctionKind::SliceFromLeft,
    ),
    (
        "slicefromright",
        &[0, 5, 9],
        JsMappingFunctionKind::SliceFromRight,
    ),
    ("right", &[0], JsMappingFunctionKind::Right),
    ("left", &[0], JsMappingFunctionKind::Left),
];

const JS_MAPPING_KNOWN_FUNCTIONS: [(&str, &[usize]); 10] = [
    ("partition", &[0]),
    ("wildcard", &[0]),
    ("splitfromleft", &[0, 5, 9]),
    ("splitfromright", &[0, 5, 9]),
    ("slicefromleft", &[0, 5, 9]),
    ("slicefromright", &[0, 5, 9]),
    ("split", &[0]),
    ("left", &[0]),
    ("right", &[0]),
    ("random", &[0]),
];

fn js_mapping_parse(token: &str) -> Result<JsMappingFunction, String> {
    if token.len() > 1 {
        if let Some(rest) = token.strip_prefix('$') {
            if let Some(index) = js_mapping_atoi(rest) {
                return Ok(JsMappingFunction {
                    kind: JsMappingFunctionKind::Wildcard,
                    wildcard_indexes: vec![index],
                    int_arg: -1,
                    string_arg: String::new(),
                });
            }
            return Ok(JsMappingFunction {
                kind: JsMappingFunctionKind::NoTransform,
                wildcard_indexes: Vec::new(),
                int_arg: -1,
                string_arg: String::new(),
            });
        }
        if js_mapping_function_token(token) {
            if js_is_account_mapping_function(token) {
                return Err(js_mapping_error(JS_MAPPING_FUNCTION_NOT_AVAILABLE, token));
            }
            if let Some(arguments) = js_mapping_function_args(token, "wildcard", &[0]) {
                let args = js_mapping_args(&arguments);
                if args.len() == 1 && args[0].is_empty() {
                    return Err(js_mapping_error(JS_MAPPING_NOT_ENOUGH_ARGS, token));
                }
                if args.len() == 1 {
                    let index = js_mapping_atoi(&args[0])
                        .ok_or_else(|| js_mapping_error(JS_MAPPING_INVALID_ARG, token))?;
                    return Ok(JsMappingFunction {
                        kind: JsMappingFunctionKind::Wildcard,
                        wildcard_indexes: vec![index],
                        int_arg: -1,
                        string_arg: String::new(),
                    });
                }
                return Err(js_mapping_error(JS_MAPPING_TOO_MANY_ARGS, token));
            }
            if let Some(arguments) = js_mapping_function_args(token, "partition", &[0]) {
                let args = js_mapping_args(&arguments);
                let partitions = js_mapping_atoi(&args[0])
                    .filter(|value| *value <= i32::MAX as i64)
                    .ok_or_else(|| js_mapping_error(JS_MAPPING_INVALID_ARG, token))?;
                let mut wildcard_indexes = Vec::new();
                for arg in &args[1..] {
                    wildcard_indexes.push(
                        js_mapping_atoi(arg)
                            .ok_or_else(|| js_mapping_error(JS_MAPPING_INVALID_ARG, token))?,
                    );
                }
                return Ok(JsMappingFunction {
                    kind: JsMappingFunctionKind::Partition,
                    wildcard_indexes,
                    int_arg: partitions,
                    string_arg: String::new(),
                });
            }
            for (name, insensitive, kind) in JS_MAPPING_INDEX_INT_FUNCTIONS {
                if let Some(arguments) = js_mapping_function_args(token, name, insensitive) {
                    let args = js_mapping_args(&arguments);
                    if args.len() < 2 {
                        return Err(js_mapping_error(JS_MAPPING_NOT_ENOUGH_ARGS, token));
                    }
                    if args.len() > 2 {
                        return Err(js_mapping_error(JS_MAPPING_TOO_MANY_ARGS, token));
                    }
                    let index = js_mapping_atoi(&args[0])
                        .ok_or_else(|| js_mapping_error(JS_MAPPING_INVALID_ARG, token))?;
                    let int_arg = js_mapping_parse_i32(&args[1])
                        .ok_or_else(|| js_mapping_error(JS_MAPPING_INVALID_ARG, token))?;
                    return Ok(JsMappingFunction {
                        kind,
                        wildcard_indexes: vec![index],
                        int_arg: int_arg as i64,
                        string_arg: String::new(),
                    });
                }
            }
            if let Some(arguments) = js_mapping_function_args(token, "split", &[0]) {
                let args = js_mapping_args(&arguments);
                if args.len() < 2 {
                    return Err(js_mapping_error(JS_MAPPING_NOT_ENOUGH_ARGS, token));
                }
                if args.len() > 2 {
                    return Err(js_mapping_error(JS_MAPPING_TOO_MANY_ARGS, token));
                }
                let index = js_mapping_atoi(&args[0])
                    .ok_or_else(|| js_mapping_error(JS_MAPPING_INVALID_ARG, token))?;
                if args[1].contains(' ') || args[1].contains('.') {
                    return Err(js_mapping_error(JS_MAPPING_INVALID_ARG, token));
                }
                return Ok(JsMappingFunction {
                    kind: JsMappingFunctionKind::Split,
                    wildcard_indexes: vec![index],
                    int_arg: -1,
                    string_arg: args[1].clone(),
                });
            }
            if let Some(arguments) = js_mapping_function_args(token, "random", &[0]) {
                let args = js_mapping_args(&arguments);
                if args.len() != 1 {
                    return Err(js_mapping_error(JS_MAPPING_NOT_ENOUGH_ARGS, token));
                }
                let int_arg = js_mapping_atoi(&args[0])
                    .filter(|value| *value <= i32::MAX as i64)
                    .ok_or_else(|| js_mapping_error(JS_MAPPING_INVALID_ARG, token))?;
                return Ok(JsMappingFunction {
                    kind: JsMappingFunctionKind::Random,
                    wildcard_indexes: Vec::new(),
                    int_arg,
                    string_arg: String::new(),
                });
            }
            return Err(js_mapping_error(JS_MAPPING_UNKNOWN_FUNCTION, token));
        }
    }
    Ok(JsMappingFunction {
        kind: JsMappingFunctionKind::NoTransform,
        wildcard_indexes: Vec::new(),
        int_arg: -1,
        string_arg: String::new(),
    })
}

fn js_mapping_known_function(token: &str) -> bool {
    JS_MAPPING_KNOWN_FUNCTIONS
        .iter()
        .any(|(name, insensitive)| js_mapping_function_args(token, name, insensitive).is_some())
}

fn js_validate_mapping(source: &str, dest: &str) -> Option<String> {
    if dest.is_empty() {
        return None;
    }
    let mut full_wildcard = false;
    for token in dest.split('.') {
        if token.is_empty() || full_wildcard {
            return Some(js_mapping_error(JS_MAPPING_INVALID_TRANSFORM, token));
        }
        if js_mapping_function_token(token) {
            if js_is_account_mapping_function(token) {
                return Some(js_mapping_error(JS_MAPPING_FUNCTION_NOT_AVAILABLE, token));
            }
            if !js_mapping_known_function(token) {
                return Some(js_mapping_error(JS_MAPPING_UNKNOWN_FUNCTION, token));
            }
            continue;
        }
        if token == ">" {
            full_wildcard = true;
        } else if token.bytes().any(js_mapping_whitespace) {
            return Some(JS_MAPPING_INVALID_TRANSFORM.to_owned());
        }
    }
    js_new_subject_transform_error(source, dest)
}

fn js_new_subject_transform_error(src: &str, dest: &str) -> Option<String> {
    if dest.is_empty() {
        return None;
    }
    let src = if src.is_empty() { ">" } else { src };
    let (source_valid, _, source_partial, source_full) = js_subject_info(src);
    let (dest_valid, dest_tokens, dest_partial, dest_full) = js_subject_info(dest);
    if !source_valid || !dest_valid || dest_partial > 0 || source_full != dest_full {
        return Some(JS_MAPPING_BAD_SUBJECT.to_owned());
    }
    if source_partial > 0 || source_full {
        for token in &dest_tokens {
            let parsed = match js_mapping_parse(token) {
                Ok(parsed) => parsed,
                Err(error) => return Some(error),
            };
            if matches!(
                parsed.kind,
                JsMappingFunctionKind::NoTransform | JsMappingFunctionKind::Random
            ) {
                continue;
            }
            for index in parsed.wildcard_indexes {
                if index > source_partial as i64 {
                    return Some(js_mapping_error(
                        JS_MAPPING_WILDCARD_INDEX,
                        &format!("{token}: [{index}]"),
                    ));
                }
            }
        }
    } else {
        for token in &dest_tokens {
            let parsed = match js_mapping_parse(token) {
                Ok(parsed) => parsed,
                Err(error) => return Some(error),
            };
            if matches!(
                parsed.kind,
                JsMappingFunctionKind::NoTransform
                    | JsMappingFunctionKind::Random
                    | JsMappingFunctionKind::Partition
            ) {
                continue;
            }
            return Some(js_mapping_error(JS_MAPPING_WILDCARD_INDEX, token));
        }
    }
    None
}

fn js_subject_is_literal(subject: &str) -> bool {
    !subject.split('.').any(|token| token == "*" || token == ">")
}

fn js_source_compose_iname(source: &Value) -> String {
    let name = source.get("name").and_then(Value::as_str).unwrap_or("");
    let mut index = name.to_owned();
    if let Some(api) = source
        .get("external")
        .and_then(Value::as_object)
        .and_then(|external| external.get("api"))
        .and_then(Value::as_str)
    {
        index.push(':');
        index.push_str(api);
    }
    if let Some(consumer) = source.get("consumer").and_then(Value::as_object) {
        if let Some(consumer_name) = consumer.get("name").and_then(Value::as_str) {
            index.push_str(":C=");
            index.push_str(consumer_name);
        }
    }
    let (from, to) = match source.get("subject_transforms").and_then(Value::as_array) {
        Some(items) if !items.is_empty() => {
            let mut sources = Vec::new();
            let mut destinations = Vec::new();
            for transform in items {
                let src = transform.get("src").and_then(Value::as_str).unwrap_or("");
                let dest = transform.get("dest").and_then(Value::as_str).unwrap_or("");
                sources.push(if src.is_empty() {
                    ">".to_owned()
                } else {
                    src.to_owned()
                });
                destinations.push(if dest.is_empty() {
                    ">".to_owned()
                } else {
                    dest.to_owned()
                });
            }
            (sources.join("\u{000c}"), destinations.join("\u{000c}"))
        }
        _ => {
            let filter = source
                .get("filter_subject")
                .and_then(Value::as_str)
                .unwrap_or("");
            (
                if filter.is_empty() {
                    ">".to_owned()
                } else {
                    filter.to_owned()
                },
                ">".to_owned(),
            )
        }
    };
    format!("{index} {from} {to}")
}

fn js_source_compose_cname(source: &Value) -> String {
    let name = source.get("name").and_then(Value::as_str).unwrap_or("");
    let mut index = name.to_owned();
    if let Some(api) = source
        .get("external")
        .and_then(Value::as_object)
        .and_then(|external| external.get("api"))
        .and_then(Value::as_str)
    {
        index.push(':');
        index.push_str(api);
    }
    let consumer_name = source
        .get("consumer")
        .and_then(Value::as_object)
        .and_then(|consumer| consumer.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("");
    format!("{index} {consumer_name}")
}

fn js_validate_stream_source_semantics(
    kind: &str,
    config: &serde_json::Map<String, Value>,
) -> Result<(), Vec<u8>> {
    if config.get("mirror").is_some_and(Value::is_object) {
        if config.get("first_seq").and_then(Value::as_u64).unwrap_or(0) > 0 {
            return Err(js_error(
                kind,
                400,
                10143,
                "stream mirrors can not have first sequence configured",
            ));
        }
        if config
            .get("sources")
            .and_then(Value::as_array)
            .is_some_and(|items| !items.is_empty())
        {
            return Err(js_error(
                kind,
                400,
                10031,
                "stream mirrors can not also contain other sources",
            ));
        }
        if config.get("allow_msg_counter").and_then(Value::as_bool) == Some(true) {
            return Err(js_error(
                kind,
                400,
                10173,
                "stream mirrors can not also calculate counters",
            ));
        }
        if config.get("allow_atomic").and_then(Value::as_bool) == Some(true) {
            return Err(js_error(
                kind,
                400,
                10198,
                "stream mirrors can not also use atomic publishing",
            ));
        }
        if config.get("allow_batched").and_then(Value::as_bool) == Some(true) {
            return Err(js_error(
                kind,
                400,
                10209,
                "stream mirrors can not also use batch publishing",
            ));
        }
        if config.get("allow_msg_schedules").and_then(Value::as_bool) == Some(true) {
            return Err(js_error(
                kind,
                400,
                10186,
                "stream mirrors can not also schedule messages",
            ));
        }
        if let Some(mirror) = config.get("mirror").and_then(Value::as_object) {
            if let Some(consumer) = mirror.get("consumer").and_then(Value::as_object) {
                let name = consumer.get("name").and_then(Value::as_str).unwrap_or("");
                let deliver = consumer
                    .get("deliver_subject")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if !js_is_valid_asset_name(name)
                    || !js_subject_is_literal(deliver)
                    || !js_is_valid_subject(deliver)
                    || mirror
                        .get("opt_start_seq")
                        .and_then(Value::as_u64)
                        .unwrap_or(0)
                        != 0
                    || mirror
                        .get("opt_start_time")
                        .is_some_and(|value| !value.is_null())
                    || !mirror
                        .get("filter_subject")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .is_empty()
                {
                    return Err(js_error(
                        kind,
                        400,
                        10213,
                        "stream mirror consumer config is invalid",
                    ));
                }
            }
            let filter = mirror
                .get("filter_subject")
                .and_then(Value::as_str)
                .unwrap_or("");
            let transforms = mirror.get("subject_transforms").and_then(Value::as_array);
            if !filter.is_empty() && transforms.is_some_and(|items| !items.is_empty()) {
                return Err(js_error(
                    kind,
                    400,
                    10150,
                    "mirror with multiple subject transforms cannot also have a single subject filter",
                ));
            }
            if config
                .get("subject_delete_marker_ttl")
                .and_then(Value::as_i64)
                .unwrap_or(0)
                > 0
            {
                return Err(js_error(
                    kind,
                    500,
                    10052,
                    "subject delete markers forbidden on mirrors",
                ));
            }
            if let Some(items) = transforms {
                for (outer, transform) in items.iter().enumerate() {
                    let src = transform.get("src").and_then(Value::as_str).unwrap_or("");
                    let dest = transform.get("dest").and_then(Value::as_str).unwrap_or("");
                    if !src.is_empty() && !js_is_valid_subject(src) {
                        return Err(js_error(
                            kind,
                            400,
                            10151,
                            &format!("mirror transform source: invalid subject {src}"),
                        ));
                    }
                    if let Some(error) = js_validate_mapping(src, dest) {
                        return Err(js_error(
                            kind,
                            400,
                            10154,
                            &format!("mirror transform: {error}"),
                        ));
                    }
                    for (inner, other) in items.iter().enumerate() {
                        if inner == outer {
                            continue;
                        }
                        let other_src = other.get("src").and_then(Value::as_str).unwrap_or("");
                        if js_subjects_collide(src, other_src) {
                            return Err(js_error(
                                kind,
                                400,
                                10152,
                                "mirror subject filters can not overlap",
                            ));
                        }
                    }
                }
            }
            if mirror.get("external").is_none_or(Value::is_null) {
                let name = mirror.get("name").and_then(Value::as_str).unwrap_or("");
                if !js_is_valid_asset_name(name) {
                    return Err(js_error(
                        kind,
                        400,
                        10142,
                        "mirrored stream name is invalid",
                    ));
                }
            }
        }
    }
    let sources_present = config
        .get("sources")
        .and_then(Value::as_array)
        .is_some_and(|items| !items.is_empty());
    if sources_present && config.get("allow_msg_schedules").and_then(Value::as_bool) == Some(true) {
        return Err(js_error(
            kind,
            400,
            10187,
            "stream source can not also schedule messages",
        ));
    }
    if let Some(sources) = config.get("sources").and_then(Value::as_array) {
        let mut index_names: Vec<String> = Vec::new();
        let mut consumer_names: Vec<String> = Vec::new();
        for source in sources {
            let name = source.get("name").and_then(Value::as_str).unwrap_or("");
            if !js_is_valid_asset_name(name) {
                return Err(js_error(kind, 400, 10141, "sourced stream name is invalid"));
            }
            let index_name = js_source_compose_iname(source);
            if index_names.contains(&index_name) {
                return Err(js_error(
                    kind,
                    400,
                    10140,
                    "duplicate source configuration detected",
                ));
            }
            index_names.push(index_name);
            let filter = source
                .get("filter_subject")
                .and_then(Value::as_str)
                .unwrap_or("");
            let transforms = source.get("subject_transforms").and_then(Value::as_array);
            if !filter.is_empty() && transforms.is_some_and(|items| !items.is_empty()) {
                return Err(js_error(
                    kind,
                    400,
                    10144,
                    "source with multiple subject transforms cannot also have a single subject filter",
                ));
            }
            if !filter.is_empty() && !js_is_valid_subject(filter) {
                return Err(js_error(
                    kind,
                    400,
                    10145,
                    &format!("source transform source: invalid subject {filter}"),
                ));
            }
            if let Some(items) = transforms {
                for transform in items {
                    let src = transform.get("src").and_then(Value::as_str).unwrap_or("");
                    let dest = transform.get("dest").and_then(Value::as_str).unwrap_or("");
                    if !src.is_empty() && !js_is_valid_subject(src) {
                        return Err(js_error(
                            kind,
                            400,
                            10145,
                            &format!("source transform source: invalid subject {src}"),
                        ));
                    }
                    if let Some(error) = js_validate_mapping(src, dest) {
                        return Err(js_error(
                            kind,
                            400,
                            10146,
                            &format!("source transform: {error}"),
                        ));
                    }
                }
                for (outer, transform) in items.iter().enumerate() {
                    let src = transform.get("src").and_then(Value::as_str).unwrap_or("");
                    for (inner, other) in items.iter().enumerate() {
                        if inner == outer {
                            continue;
                        }
                        let other_src = other.get("src").and_then(Value::as_str).unwrap_or("");
                        if js_subject_is_subset_match(src, other_src) {
                            return Err(js_error(
                                kind,
                                400,
                                10147,
                                "source filters can not overlap",
                            ));
                        }
                    }
                }
            }
            if let Some(consumer) = source.get("consumer").and_then(Value::as_object) {
                let consumer_name = consumer.get("name").and_then(Value::as_str).unwrap_or("");
                let deliver = consumer
                    .get("deliver_subject")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if !js_is_valid_asset_name(consumer_name)
                    || !js_subject_is_literal(deliver)
                    || !js_is_valid_subject(deliver)
                    || source
                        .get("opt_start_seq")
                        .and_then(Value::as_u64)
                        .unwrap_or(0)
                        != 0
                    || source
                        .get("opt_start_time")
                        .is_some_and(|value| !value.is_null())
                    || !filter.is_empty()
                {
                    return Err(js_error(
                        kind,
                        400,
                        10215,
                        "stream source consumer config is invalid",
                    ));
                }
                let consumer_key = js_source_compose_cname(source);
                if consumer_names.contains(&consumer_key) {
                    return Err(js_error(
                        kind,
                        400,
                        10216,
                        "duplicate stream source consumer detected",
                    ));
                }
                consumer_names.push(consumer_key);
            }
        }
    }
    Ok(())
}

struct JsTransformToken {
    kind: JsMappingFunctionKind,
    raw: String,
    source_indexes: Vec<usize>,
    int_arg: i64,
    string_arg: String,
}

fn js_fnv32a(data: &[u8]) -> u32 {
    let mut hash: u32 = 0x811c_9dc5;
    for byte in data {
        hash ^= u32::from(*byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

fn js_transform_subject(src: &str, dest: &str, subject: &str) -> Option<String> {
    if dest.is_empty() {
        return None;
    }
    let src = if src.is_empty() { ">" } else { src };
    if src == ">" && dest == ">" {
        return Some(subject.to_owned());
    }
    if subject.is_empty() {
        return None;
    }
    let tokens: Vec<&str> = subject.split('.').collect();
    if tokens
        .iter()
        .any(|token| token.is_empty() || *token == "*" || *token == ">")
    {
        return None;
    }
    if src != ">" && !js_subject_is_subset_match(subject, src) {
        return None;
    }
    Some(js_transform_tokenized_subject(src, dest, &tokens))
}

fn js_transform_tokenized_subject(src: &str, dest: &str, tokens: &[&str]) -> String {
    let stoks: Vec<&str> = src.split('.').collect();
    let dtoks: Vec<&str> = dest.split('.').collect();
    let mut wildcard_positions = std::collections::HashMap::new();
    let mut partial_count = 0usize;
    for (index, token) in stoks.iter().enumerate() {
        if *token == "*" {
            partial_count += 1;
            wildcard_positions.insert(partial_count, index);
        }
    }
    let mut descriptors = Vec::new();
    for token in &dtoks {
        if let Ok(parsed) = js_mapping_parse(token) {
            let source_indexes = parsed
                .wildcard_indexes
                .iter()
                .filter_map(|wildcard_index| {
                    if *wildcard_index > 0 {
                        wildcard_positions.get(&(*wildcard_index as usize)).copied()
                    } else {
                        None
                    }
                })
                .collect();
            descriptors.push(JsTransformToken {
                kind: parsed.kind,
                raw: (*token).to_owned(),
                source_indexes,
                int_arg: parsed.int_arg,
                string_arg: parsed.string_arg,
            });
        } else {
            descriptors.push(JsTransformToken {
                kind: JsMappingFunctionKind::NoTransform,
                raw: (*token).to_owned(),
                source_indexes: Vec::new(),
                int_arg: -1,
                string_arg: String::new(),
            });
        }
    }
    if descriptors.is_empty() {
        return dest.to_owned();
    }
    let mut out: Vec<u8> = Vec::new();
    let last = descriptors.len() - 1;
    for (index, descriptor) in descriptors.iter().enumerate() {
        if descriptor.kind == JsMappingFunctionKind::NoTransform {
            if descriptor.raw == ">" {
                break;
            }
            out.extend_from_slice(descriptor.raw.as_bytes());
        } else {
            match descriptor.kind {
                JsMappingFunctionKind::Partition => {
                    let key: Vec<u8> = if descriptor.source_indexes.is_empty() {
                        tokens.join(".").into_bytes()
                    } else {
                        descriptor
                            .source_indexes
                            .iter()
                            .flat_map(|source_index| {
                                tokens
                                    .get(*source_index)
                                    .map(|token| token.as_bytes().to_vec())
                                    .unwrap_or_default()
                            })
                            .collect()
                    };
                    let buckets = descriptor.int_arg as u32;
                    if buckets == 0 {
                        out.extend_from_slice(b"0");
                    } else {
                        let partition = js_fnv32a(&key) % buckets;
                        out.extend_from_slice(partition.to_string().as_bytes());
                    }
                }
                JsMappingFunctionKind::Wildcard => {
                    if let Some(source_index) = descriptor.source_indexes.first() {
                        if let Some(token) = tokens.get(*source_index) {
                            out.extend_from_slice(token.as_bytes());
                        }
                    }
                }
                JsMappingFunctionKind::SplitFromLeft => {
                    if let Some(source_index) = descriptor.source_indexes.first() {
                        if let Some(token) = tokens.get(*source_index) {
                            let bytes = token.as_bytes();
                            let position = descriptor.int_arg;
                            if position > 0 && (position as usize) < bytes.len() {
                                out.extend_from_slice(&bytes[..position as usize]);
                                out.push(b'.');
                                out.extend_from_slice(&bytes[position as usize..]);
                            } else {
                                out.extend_from_slice(bytes);
                            }
                        }
                    }
                }
                JsMappingFunctionKind::SplitFromRight => {
                    if let Some(source_index) = descriptor.source_indexes.first() {
                        if let Some(token) = tokens.get(*source_index) {
                            let bytes = token.as_bytes();
                            let position = descriptor.int_arg;
                            if position > 0 && (position as usize) < bytes.len() {
                                out.extend_from_slice(&bytes[..bytes.len() - position as usize]);
                                out.push(b'.');
                                out.extend_from_slice(&bytes[bytes.len() - position as usize..]);
                            } else {
                                out.extend_from_slice(bytes);
                            }
                        }
                    }
                }
                JsMappingFunctionKind::SliceFromLeft => {
                    if let Some(source_index) = descriptor.source_indexes.first() {
                        if let Some(token) = tokens.get(*source_index) {
                            let bytes = token.as_bytes();
                            let length = bytes.len();
                            let size = descriptor.int_arg;
                            if size > 0 && (size as usize) < length {
                                let size = size as usize;
                                let mut offset = 0usize;
                                while offset + size <= length {
                                    if offset != 0 {
                                        out.push(b'.');
                                    }
                                    out.extend_from_slice(&bytes[offset..offset + size]);
                                    if offset + size != length && offset + size + size > length {
                                        out.push(b'.');
                                        out.extend_from_slice(&bytes[offset + size..]);
                                        break;
                                    }
                                    offset += size;
                                }
                            } else {
                                out.extend_from_slice(bytes);
                            }
                        }
                    }
                }
                JsMappingFunctionKind::SliceFromRight => {
                    if let Some(source_index) = descriptor.source_indexes.first() {
                        if let Some(token) = tokens.get(*source_index) {
                            let bytes = token.as_bytes();
                            let length = bytes.len();
                            let size = descriptor.int_arg;
                            if size > 0 && (size as usize) < length {
                                let size = size as usize;
                                let remainder = length % size;
                                if remainder > 0 {
                                    out.extend_from_slice(&bytes[..remainder]);
                                    out.push(b'.');
                                }
                                let mut offset = remainder;
                                while offset + size <= length {
                                    out.extend_from_slice(&bytes[offset..offset + size]);
                                    if offset + size < length {
                                        out.push(b'.');
                                    }
                                    offset += size;
                                }
                            } else {
                                out.extend_from_slice(bytes);
                            }
                        }
                    }
                }
                JsMappingFunctionKind::Split => {
                    if let Some(source_index) = descriptor.source_indexes.first() {
                        if let Some(token) = tokens.get(*source_index) {
                            let splits: Vec<&str> = if descriptor.string_arg.is_empty() {
                                token.split("").collect()
                            } else {
                                token.split(descriptor.string_arg.as_str()).collect()
                            };
                            for (j, split) in splits.iter().enumerate() {
                                if !split.is_empty() {
                                    out.extend_from_slice(split.as_bytes());
                                }
                                if j < splits.len() - 1
                                    && !splits[j + 1].is_empty()
                                    && !(j == 0 && split.is_empty())
                                {
                                    out.push(b'.');
                                }
                            }
                        }
                    }
                }
                JsMappingFunctionKind::Left => {
                    if let Some(source_index) = descriptor.source_indexes.first() {
                        if let Some(token) = tokens.get(*source_index) {
                            let bytes = token.as_bytes();
                            let size = descriptor.int_arg;
                            if size > 0 && (size as usize) < bytes.len() {
                                out.extend_from_slice(&bytes[..size as usize]);
                            } else {
                                out.extend_from_slice(bytes);
                            }
                        }
                    }
                }
                JsMappingFunctionKind::Right => {
                    if let Some(source_index) = descriptor.source_indexes.first() {
                        if let Some(token) = tokens.get(*source_index) {
                            let bytes = token.as_bytes();
                            let size = descriptor.int_arg;
                            if size > 0 && (size as usize) < bytes.len() {
                                out.extend_from_slice(&bytes[bytes.len() - size as usize..]);
                            } else {
                                out.extend_from_slice(bytes);
                            }
                        }
                    }
                }
                JsMappingFunctionKind::Random => {
                    let ceiling = descriptor.int_arg;
                    let value = if ceiling == 0 {
                        0
                    } else {
                        fastrand::i32(..) % ceiling as i32
                    };
                    out.extend_from_slice(value.to_string().as_bytes());
                }
                JsMappingFunctionKind::NoTransform => {}
            }
        }
        if index < last {
            out.push(b'.');
        }
    }
    if dtoks.last().is_some_and(|token| *token == ">") {
        let start = stoks.len().saturating_sub(1);
        for (index, token) in tokens.iter().enumerate().skip(start) {
            out.extend_from_slice(token.as_bytes());
            if index + 1 < tokens.len() {
                out.push(b'.');
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn js_stream_input_subject(config: &Value, subject: &str) -> Option<String> {
    let transform = config.get("subject_transform").and_then(Value::as_object)?;
    let source = transform.get("src").and_then(Value::as_str).unwrap_or("");
    let destination = transform.get("dest").and_then(Value::as_str).unwrap_or("");
    js_transform_subject(source, destination, subject)
}

fn js_stream_source_subjects(
    streams: &HashMap<String, JsStream>,
    name: &str,
    collected: &mut Vec<String>,
) -> Option<(i64, bool)> {
    let stream = streams.get(name)?;
    collected.extend(stream.subjects.iter().cloned());
    let max_msg_size = stream
        .config
        .get("max_msg_size")
        .and_then(Value::as_i64)
        .unwrap_or(-1);
    let allow_direct = stream
        .config
        .get("allow_direct")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Some((max_msg_size, allow_direct))
}

type JsStreamGraphNode = (
    String,
    Vec<String>,
    Option<(String, bool)>,
    Vec<(String, bool, String)>,
);

fn js_stream_graph_node(subjects: &[String], config: &Value) -> JsStreamGraphNode {
    let name = config
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let mirror = config
        .get("mirror")
        .and_then(Value::as_object)
        .map(|mirror| {
            (
                mirror
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
                mirror.get("external").is_some_and(Value::is_object),
            )
        });
    let sources = config
        .get("sources")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(|source| {
                    (
                        source
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned(),
                        source.get("external").is_some_and(Value::is_object),
                        source
                            .get("filter_subject")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned(),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    (name, subjects.to_vec(), mirror, sources)
}

fn js_stream_subjects_overlap_existing(
    subjects: &[String],
    streams: &HashMap<String, JsStream>,
    exclude: Option<&str>,
) -> bool {
    streams.iter().any(|(name, stream)| {
        exclude != Some(name.as_str())
            && stream.subjects.iter().any(|existing| {
                subjects
                    .iter()
                    .any(|subject| js_subjects_collide(subject, existing))
            })
    })
}

fn js_validate_stream_cross_stream(
    kind: &str,
    config: &mut Value,
    subjects: &[String],
    pedantic: bool,
    streams: &HashMap<String, JsStream>,
) -> Result<(), Vec<u8>> {
    let configured_max_msg_size = config
        .get("max_msg_size")
        .and_then(Value::as_i64)
        .unwrap_or(-1);
    let mut stream_subjects: Vec<String> = Vec::new();
    let mut delivery_prefixes: Vec<String> = Vec::new();
    let mut api_prefixes: Vec<String> = Vec::new();
    let mirror_config = config
        .get("mirror")
        .and_then(Value::as_object)
        .map(|mirror| {
            (
                mirror.get("external").is_some_and(Value::is_object),
                mirror
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
                mirror
                    .get("external")
                    .and_then(Value::as_object)
                    .map(|external| {
                        (
                            external
                                .get("api")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned(),
                            external
                                .get("deliver")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned(),
                        )
                    }),
            )
        });
    if let Some((external, name, external_prefixes)) = mirror_config {
        if external {
            if let Some((api, deliver)) = external_prefixes {
                if !deliver.is_empty() {
                    delivery_prefixes.push(deliver);
                }
                if !api.is_empty() {
                    api_prefixes.push(api);
                }
            }
        } else if let Some((source_max_msg_size, allow_direct)) =
            js_stream_source_subjects(streams, &name, &mut stream_subjects)
        {
            if configured_max_msg_size > 0
                && source_max_msg_size > 0
                && configured_max_msg_size < source_max_msg_size
            {
                return Err(js_error(
                    kind,
                    400,
                    10030,
                    "stream mirror must have max message size >= source",
                ));
            }
            let mirror_direct = config
                .get("mirror_direct")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if pedantic && mirror_direct != allow_direct {
                return Err(js_error(
                    kind,
                    400,
                    10157,
                    "pedantic mode: origin stream has direct get set, mirror has it disabled",
                ));
            }
            config["mirror_direct"] = Value::Bool(allow_direct);
        }
    }
    if let Some(sources) = config.get("sources").and_then(Value::as_array) {
        for source in sources {
            let external = source.get("external").is_some_and(Value::is_object);
            if external {
                if let Some(external) = source.get("external").and_then(Value::as_object) {
                    if let Some(deliver) = external.get("deliver").and_then(Value::as_str) {
                        if !deliver.is_empty() {
                            delivery_prefixes.push(deliver.to_owned());
                        }
                    }
                    if let Some(api) = external.get("api").and_then(Value::as_str) {
                        if !api.is_empty() {
                            api_prefixes.push(api.to_owned());
                        }
                    }
                }
            } else {
                let name = source.get("name").and_then(Value::as_str).unwrap_or("");
                if let Some((source_max_msg_size, _)) =
                    js_stream_source_subjects(streams, name, &mut stream_subjects)
                {
                    if configured_max_msg_size > 0
                        && source_max_msg_size > 0
                        && configured_max_msg_size < source_max_msg_size
                    {
                        return Err(js_error(
                            kind,
                            400,
                            10046,
                            "stream source must have max message size >= target",
                        ));
                    }
                }
            }
        }
    }
    for prefix in &delivery_prefixes {
        if !js_is_valid_subject(prefix) || !js_subject_is_literal(prefix) {
            return Err(js_error(
                kind,
                400,
                10024,
                &format!("stream external delivery prefix {prefix} must not contain wildcards"),
            ));
        }
        for subject in &stream_subjects {
            if js_subjects_collide(subject, &format!("{prefix}.{subject}")) {
                return Err(js_error(
                    kind,
                    400,
                    10022,
                    &format!(
                        "stream external delivery prefix {prefix} overlaps with stream subject {subject}"
                    ),
                ));
            }
        }
    }
    for prefix in &api_prefixes {
        if !js_is_valid_subject(prefix) || !js_subject_is_literal(prefix) {
            return Err(js_error(
                kind,
                500,
                10052,
                &format!(
                    "stream external api prefix \"{prefix}\" must be a valid subject without wildcards"
                ),
            ));
        }
        if js_subjects_collide(prefix, "$JS.API") {
            return Err(js_error(
                kind,
                400,
                10021,
                &format!("stream external api prefix {prefix} must not overlap with $JS.API"),
            ));
        }
    }
    let mut visited: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut queue: std::collections::VecDeque<JsStreamGraphNode> =
        std::collections::VecDeque::new();
    queue.push_back(js_stream_graph_node(subjects, config));
    while let Some((name, node_subjects, mirror, sources)) = queue.pop_front() {
        visited.insert(name);
        for (source_name, external, filter) in &sources {
            if *external {
                continue;
            }
            if visited.contains(source_name) {
                let overlaps = filter.is_empty()
                    || node_subjects
                        .iter()
                        .any(|subject| js_subjects_collide(subject, filter));
                if overlaps {
                    return Err(js_error(kind, 500, 10052, "detected cycle"));
                }
            } else if let Some(stream) = streams.get(source_name) {
                queue.push_back(js_stream_graph_node(&stream.subjects, &stream.config));
            }
        }
        if let Some((mirror_name, external)) = &mirror {
            if !*external {
                if visited.contains(mirror_name) {
                    return Err(js_error(kind, 500, 10052, "detected cycle"));
                }
                if let Some(stream) = streams.get(mirror_name) {
                    queue.push_back(js_stream_graph_node(&stream.subjects, &stream.config));
                }
            }
        }
    }
    Ok(())
}

fn js_validate_stream_object_fields(
    kind: &str,
    config: &mut serde_json::Map<String, Value>,
    subjects: &[String],
    pedantic: bool,
) -> Result<(), Vec<u8>> {
    if config.get("subject_transform").is_some_and(Value::is_null) {
        config.remove("subject_transform");
    }
    if config.get("republish").is_some_and(Value::is_null) {
        config.remove("republish");
    }
    if config.get("mirror").is_some_and(Value::is_null) {
        config.remove("mirror");
    }
    if config.get("sources").is_some_and(|value| {
        value.is_null() || value.as_array().is_some_and(|items| items.is_empty())
    }) {
        config.remove("sources");
    }
    if let Some(transform) = config.get("subject_transform").and_then(Value::as_object) {
        let source = transform.get("src").and_then(Value::as_str).unwrap_or("");
        let destination = transform.get("dest").and_then(Value::as_str).unwrap_or("");
        if !source.is_empty() && !js_is_valid_subject(source) {
            return Err(js_error(
                kind,
                400,
                10155,
                &format!("stream transform source: invalid subject {source}"),
            ));
        }
        if let Some(error) = js_validate_mapping(source, destination) {
            return Err(js_error(
                kind,
                400,
                10156,
                &format!("stream transform: {error}"),
            ));
        }
    }
    let transform_pair = config
        .get("subject_transform")
        .and_then(Value::as_object)
        .map(|transform| {
            (
                transform
                    .get("src")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
                transform
                    .get("dest")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
            )
        });
    if let Some(republish) = config.get_mut("republish").and_then(Value::as_object_mut) {
        let mut source = republish
            .get("src")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let mut destination = republish
            .get("dest")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if source.is_empty() {
            if pedantic {
                return Err(js_error(
                    kind,
                    400,
                    10157,
                    "pedantic mode: republish source can not be empty",
                ));
            }
            source = ">".to_owned();
        }
        if destination == ">" && source == ">" {
            if let Some((transform_source, transform_destination)) = &transform_pair {
                if subjects.len() == 1 && transform_source == &subjects[0] {
                    if pedantic {
                        return Err(js_error(
                            kind,
                            400,
                            10157,
                            "pedantic mode: implicit republish based on subject transform",
                        ));
                    }
                    source = transform_destination.clone();
                    destination = transform_destination.clone();
                }
            }
        }
        for subject in subjects {
            if js_subjects_collide(&destination, subject) {
                return Err(js_error(
                    kind,
                    500,
                    10052,
                    "stream configuration for republish destination forms a cycle",
                ));
            }
        }
        if js_new_subject_transform_error(&source, &destination).is_some() {
            return Err(js_error(
                kind,
                500,
                10052,
                &format!(
                    "stream configuration for republish with transform from '{source}' to '{destination}' not valid"
                ),
            ));
        }
        republish.insert("src".to_owned(), Value::String(source));
        republish.insert("dest".to_owned(), Value::String(destination));
    }
    if config.get("placement").is_some_and(Value::is_null) {
        config.remove("placement");
    }
    let mut remove_placement = false;
    let mut placement_tags_is_array = false;
    if let Some(placement) = config.get_mut("placement").and_then(Value::as_object_mut) {
        for field in ["cluster", "preferred"] {
            let remove = placement
                .get(field)
                .is_some_and(|value| value.is_null() || value.as_str() == Some(""));
            if remove {
                placement.remove(field);
            }
        }
        let remove_tags = match placement.get("tags") {
            None => false,
            Some(Value::Null) => true,
            Some(Value::Array(items)) => {
                placement_tags_is_array = true;
                items.is_empty()
            }
            Some(_) => false,
        };
        if remove_tags {
            placement.remove("tags");
        }
        if placement.is_empty() && !placement_tags_is_array {
            remove_placement = true;
        }
    }
    if remove_placement {
        config.remove("placement");
    }
    if config
        .get("placement")
        .and_then(Value::as_object)
        .and_then(|placement| placement.get("preferred"))
        .is_some_and(|preferred| preferred.as_str().is_some_and(|value| !value.is_empty()))
    {
        return Err(js_error(
            kind,
            500,
            10052,
            "preferred server not permitted in placement",
        ));
    }
    Ok(())
}

fn js_parse_create(
    name: &str,
    payload: &[u8],
    strict: bool,
    max_duplicate_window_ns: u64,
) -> Result<(Value, Vec<String>), Vec<u8>> {
    let kind = "stream_create_response";
    let request = js_decode_stream_config_request(payload, strict)?;
    let Value::Object(mut config) = request else {
        unreachable!("stream request decoding always yields an object");
    };
    js_normalize_stream_source_times(&mut config);
    let raw_request = serde_json::from_slice::<JsOrderedJsonObject>(payload).ok();
    if strict {
        if let Some(field) = js_stream_create_unknown_field(payload) {
            return Err(js_error(
                kind,
                400,
                10025,
                &format!("invalid JSON: json: unknown field \"{field}\""),
            ));
        }
    }
    if let Some(pedantic) = config.get("pedantic") {
        if !matches!(pedantic, Value::Null | Value::Bool(_)) {
            return Err(js_error(
                kind,
                400,
                10025,
                &format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.pedantic of type bool",
                    js_json_go_kind(pedantic)
                ),
            ));
        }
    }
    let request_name = match config.get("name") {
        None | Some(Value::Null) => "",
        Some(Value::String(value)) => value.as_str(),
        Some(other) => {
            return Err(js_error(
                kind,
                400,
                10025,
                &format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.name of type string",
                    js_json_go_kind(other)
                ),
            ));
        }
    };
    if request_name != name {
        return Err(js_error(
            kind,
            400,
            10056,
            "stream name in subject does not match request",
        ));
    }
    if name.contains(['/', '\\']) {
        return Err(js_error(
            kind,
            400,
            10128,
            "Stream name can not contain path separators",
        ));
    }
    let pedantic = config
        .get("pedantic")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    config.remove("pedantic");
    js_validate_stream_create_config_fields(kind, &mut config, raw_request.as_ref())?;
    if config.get("sealed").and_then(Value::as_bool) == Some(true) {
        return Err(js_error(
            kind,
            500,
            10052,
            "stream configuration for create can not be sealed",
        ));
    }
    if config.get("mirror_direct").and_then(Value::as_bool) == Some(true)
        && config.get("mirror").is_none_or(Value::is_null)
    {
        return Err(js_error(
            kind,
            500,
            10052,
            "stream has no mirror but does have mirror direct",
        ));
    }
    if !js_is_valid_asset_name(name) {
        return Err(js_error(
            kind,
            500,
            10052,
            "stream name is required and can not contain '.', '*', '>', '\\', '/'",
        ));
    }
    if name.len() > 255 {
        return Err(js_error(
            kind,
            500,
            10052,
            "stream name is too long, maximum allowed is 255",
        ));
    }
    let description_len = config
        .get("description")
        .and_then(Value::as_str)
        .map(str::len)
        .unwrap_or(0);
    if description_len > 4096 {
        return Err(js_error(
            kind,
            500,
            10052,
            "stream description is too long, maximum allowed is 4096",
        ));
    }
    if let Some(metadata) = config.get_mut("metadata").and_then(Value::as_object_mut) {
        metadata.remove("_nats.level");
        metadata.remove("_nats.ver");
    }
    let required_level_for_metadata = js_required_api_level(&config);
    let metadata_len = config
        .get("metadata")
        .and_then(Value::as_object)
        .map(|metadata| {
            metadata
                .iter()
                .map(|(key, value)| key.len() + value.as_str().map(str::len).unwrap_or(0))
                .sum::<usize>()
        })
        .unwrap_or(0)
        + "_nats.req.level".len()
        + required_level_for_metadata.len();
    if metadata_len > 131_072 {
        return Err(js_error(
            kind,
            500,
            10052,
            "stream metadata exceeds maximum size of 131072 bytes",
        ));
    }
    let requested_replicas = config
        .get("num_replicas")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    if requested_replicas > 5 {
        return Err(js_error(kind, 500, 10052, "maximum replicas is 5"));
    }
    if requested_replicas < 0 {
        return Err(js_error(
            kind,
            400,
            10133,
            "replicas count cannot be negative",
        ));
    }
    let mut subjects: Vec<String> = config
        .get("subjects")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let mirror_present = config.get("mirror").is_some_and(Value::is_object);
    let sources_present = config
        .get("sources")
        .and_then(Value::as_array)
        .is_some_and(|sources| !sources.is_empty());
    if subjects.is_empty() {
        if !mirror_present && !sources_present {
            subjects.push(name.to_owned());
            config.insert("subjects".to_owned(), serde_json::json!([name]));
        }
    } else {
        if mirror_present {
            return Err(js_error(
                kind,
                400,
                10034,
                "stream mirrors can not contain subjects",
            ));
        }
        let no_ack = config
            .get("no_ack")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let replicas = config
            .get("num_replicas")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
        for (index, subject) in subjects.iter().enumerate() {
            if !js_is_valid_subject(subject) {
                return Err(js_error(kind, 500, 10052, "invalid subject"));
            }
            if seen.contains(subject.as_str()) {
                return Err(js_error(kind, 500, 10052, "duplicate subjects detected"));
            }
            if subject == ">" {
                if !no_ack {
                    return Err(js_error(
                        kind,
                        500,
                        10052,
                        "capturing all subjects requires no-ack to be true",
                    ));
                }
                if replicas != 1 && replicas != 0 {
                    return Err(js_error(
                        kind,
                        500,
                        10052,
                        "capturing all subjects requires replicas of 1",
                    ));
                }
            }
            if !no_ack {
                for namespace in ["$JS.>", "$JSC.>", "$NRG.>"] {
                    if js_subjects_collide(subject, namespace)
                        && !js_subject_is_subset_match(subject, "$JS.EVENT.>")
                    {
                        return Err(js_error(
                            kind,
                            500,
                            10052,
                            "subjects that overlap with jetstream api require no-ack to be true",
                        ));
                    }
                }
                if js_subjects_collide(subject, "$SYS.>")
                    && !js_subject_is_subset_match(subject, "$SYS.ACCOUNT.>")
                {
                    return Err(js_error(
                        kind,
                        500,
                        10052,
                        "subjects that overlap with system api require no-ack to be true",
                    ));
                }
            }
            for later in &subjects[index + 1..] {
                if js_subjects_collide(later, subject) {
                    return Err(js_error(
                        kind,
                        500,
                        10052,
                        &format!("subject {subject:?} overlaps with {later:?}"),
                    ));
                }
            }
            seen.insert(subject.as_str());
        }
    }
    let storage = config
        .get("storage")
        .and_then(Value::as_str)
        .unwrap_or("file")
        .to_owned();
    if storage != "memory" && storage != "file" {
        return Err(js_error(
            kind,
            400,
            10003,
            "unsupported storage; supported values: \"memory\", \"file\"",
        ));
    }
    config.insert("name".into(), Value::String(name.to_owned()));
    config.insert("storage".into(), Value::String(storage));
    let has_mirror_config = config.get("mirror").is_some_and(Value::is_object);
    let has_sources_config = config
        .get("sources")
        .and_then(Value::as_array)
        .is_some_and(|items| !items.is_empty());
    let duplicate_window_was_zero = config
        .get("duplicate_window")
        .and_then(Value::as_i64)
        .unwrap_or(0)
        == 0;
    let defaults = [
        ("retention", serde_json::json!("limits")),
        ("max_consumers", serde_json::json!(-1)),
        ("max_msgs", serde_json::json!(-1)),
        ("max_bytes", serde_json::json!(-1)),
        ("max_age", serde_json::json!(0)),
        ("max_msgs_per_subject", serde_json::json!(-1)),
        ("max_msg_size", serde_json::json!(-1)),
        ("discard", serde_json::json!("old")),
        ("num_replicas", serde_json::json!(1)),
        ("compression", serde_json::json!("none")),
        ("allow_direct", serde_json::json!(false)),
        ("mirror_direct", serde_json::json!(false)),
        ("sealed", serde_json::json!(false)),
        ("deny_delete", serde_json::json!(false)),
        ("deny_purge", serde_json::json!(false)),
        ("allow_rollup_hdrs", serde_json::json!(false)),
        ("consumer_limits", serde_json::json!({})),
        ("allow_msg_ttl", serde_json::json!(false)),
    ];
    for (key, value) in defaults {
        config.entry(key.to_owned()).or_insert(value);
    }
    for (field, label) in [
        ("max_consumers", "max_consumers"),
        ("max_msgs", "max_msgs"),
        ("max_bytes", "max_bytes"),
        ("max_msgs_per_subject", "max_msgs_per_subject"),
        ("max_msg_size", "max_msg_size"),
    ] {
        let Some(limit) = config.get(field).and_then(Value::as_i64) else {
            continue;
        };
        if limit == 0 || limit < -1 {
            if pedantic && limit < -1 {
                return Err(js_error(
                    kind,
                    400,
                    10157,
                    &format!("pedantic mode: {label} must be set to -1"),
                ));
            }
            config.insert(field.to_owned(), serde_json::json!(-1));
        }
    }
    let max_age = config.get("max_age").and_then(Value::as_i64).unwrap_or(0);
    if max_age < 0 {
        return Err(js_error(kind, 500, 10052, "max age can not be negative"));
    }
    if max_age != 0 && max_age < 100_000_000 {
        return Err(js_error(kind, 500, 10052, "max age needs to be >= 100ms"));
    }
    if !has_mirror_config && !has_sources_config && duplicate_window_was_zero {
        let mut max_window = 120_000_000_000u64;
        if max_duplicate_window_ns > 0 && max_window > max_duplicate_window_ns {
            if pedantic {
                return Err(js_error(
                    kind,
                    400,
                    10157,
                    "pedantic mode: duplicate window limits are higher than current limits",
                ));
            }
            max_window = max_duplicate_window_ns;
        }
        let mut duplicate_window = max_window;
        if max_age != 0 && (max_age as u64) < max_window {
            if pedantic {
                return Err(js_error(
                    kind,
                    400,
                    10157,
                    "pedantic mode: duplicate window cannot be bigger than max age",
                ));
            }
            duplicate_window = max_age as u64;
        }
        config.insert(
            "duplicate_window".to_owned(),
            serde_json::json!(duplicate_window),
        );
    }
    if let Some(window) = config.get("duplicate_window").and_then(Value::as_i64) {
        if window < 0 {
            return Err(js_error(
                kind,
                500,
                10052,
                "duplicates window can not be negative",
            ));
        }
        if max_age != 0 && window > max_age {
            return Err(js_error(
                kind,
                500,
                10052,
                "duplicates window can not be larger then max age",
            ));
        }
        if max_duplicate_window_ns > 0 && (window as u64) > max_duplicate_window_ns {
            return Err(js_error(
                kind,
                500,
                10052,
                &format!(
                    "duplicates window can not be larger then server limit of {}",
                    js_go_duration_string(max_duplicate_window_ns)
                ),
            ));
        }
        if window > 0 && window < 100_000_000 {
            return Err(js_error(
                kind,
                500,
                10052,
                "duplicates window needs to be >= 100ms",
            ));
        }
    }
    if config.get("deny_purge").and_then(Value::as_bool) == Some(true)
        && config.get("allow_rollup_hdrs").and_then(Value::as_bool) == Some(true)
    {
        return Err(js_error(
            kind,
            500,
            10052,
            "roll-ups require the purge permission",
        ));
    }
    if config.get("allow_msg_counter").and_then(Value::as_bool) == Some(true) {
        if config.get("discard").and_then(Value::as_str) == Some("new") {
            return Err(js_error(
                kind,
                500,
                10052,
                "counter stream cannot use discard new",
            ));
        }
        if config.get("allow_msg_ttl").and_then(Value::as_bool) == Some(true) {
            return Err(js_error(
                kind,
                500,
                10052,
                "counter stream cannot use message TTLs",
            ));
        }
        if config.get("allow_msg_schedules").and_then(Value::as_bool) == Some(true) {
            return Err(js_error(
                kind,
                500,
                10052,
                "counter stream cannot use message schedules",
            ));
        }
        if config
            .get("retention")
            .and_then(Value::as_str)
            .unwrap_or("limits")
            != "limits"
        {
            return Err(js_error(
                kind,
                500,
                10052,
                "counter stream can only use limits retention",
            ));
        }
    }
    if config
        .get("discard_new_per_subject")
        .and_then(Value::as_bool)
        == Some(true)
    {
        if config.get("discard").and_then(Value::as_str) != Some("new") {
            return Err(js_error(
                kind,
                500,
                10052,
                "discard new per subject requires discard new policy to be set",
            ));
        }
        if config
            .get("max_msgs_per_subject")
            .and_then(Value::as_i64)
            .unwrap_or(-1)
            <= 0
        {
            return Err(js_error(
                kind,
                500,
                10052,
                "discard new per subject requires max msgs per subject > 0",
            ));
        }
    }
    if let Some(ttl) = config
        .get("subject_delete_marker_ttl")
        .and_then(Value::as_i64)
    {
        if ttl < 0 {
            return Err(js_error(
                kind,
                500,
                10052,
                "subject delete marker TTL must not be negative",
            ));
        }
        if ttl > 0 {
            if ttl < 1_000_000_000 {
                return Err(js_error(
                    kind,
                    500,
                    10052,
                    "subject delete marker TTL must be at least 1 second",
                ));
            }
            if config.get("allow_msg_ttl").and_then(Value::as_bool) != Some(true) {
                if pedantic {
                    return Err(js_error(
                        kind,
                        500,
                        10052,
                        "subject delete marker cannot be set if message TTLs are disabled",
                    ));
                }
                config.insert("allow_msg_ttl".to_owned(), serde_json::json!(true));
            }
            if config.get("allow_rollup_hdrs").and_then(Value::as_bool) != Some(true) {
                if pedantic {
                    return Err(js_error(
                        kind,
                        500,
                        10052,
                        "subject delete marker cannot be set if roll-ups are disabled",
                    ));
                }
                config.insert("allow_rollup_hdrs".to_owned(), serde_json::json!(true));
                config.insert("deny_purge".to_owned(), serde_json::json!(false));
            }
        }
    }
    if config.get("allow_msg_schedules").and_then(Value::as_bool) == Some(true) {
        if config.get("discard").and_then(Value::as_str) == Some("new") {
            return Err(js_error(
                kind,
                500,
                10052,
                "message scheduling cannot use discard new",
            ));
        }
        if config.get("allow_rollup_hdrs").and_then(Value::as_bool) != Some(true) {
            if pedantic {
                return Err(js_error(
                    kind,
                    500,
                    10052,
                    "message scheduling cannot be set if roll-ups are disabled",
                ));
            }
            config.insert("allow_rollup_hdrs".to_owned(), serde_json::json!(true));
            config.insert("deny_purge".to_owned(), serde_json::json!(false));
        }
    }
    if config.get("persist_mode").and_then(Value::as_str) == Some("async") {
        if config.get("storage").and_then(Value::as_str) != Some("file") {
            return Err(js_error(
                kind,
                500,
                10052,
                "async persist mode is only supported on file storage",
            ));
        }
        if config
            .get("num_replicas")
            .and_then(Value::as_u64)
            .is_some_and(|replicas| replicas > 1)
        {
            return Err(js_error(
                kind,
                500,
                10052,
                "async persist mode is not supported on replicated streams",
            ));
        }
        if config.get("allow_atomic").and_then(Value::as_bool) == Some(true) {
            return Err(js_error(
                kind,
                500,
                10052,
                "async persist mode is not supported with atomic batch publish",
            ));
        }
    }
    js_validate_stream_source_semantics(kind, &config)?;
    if config.get("subject_transform").is_some_and(Value::is_null) {
        config.remove("subject_transform");
    }
    if config.get("republish").is_some_and(Value::is_null) {
        config.remove("republish");
    }
    if config.get("mirror").is_some_and(Value::is_null) {
        config.remove("mirror");
    }
    if config.get("sources").is_some_and(|value| {
        value.is_null() || value.as_array().is_some_and(|items| items.is_empty())
    }) {
        config.remove("sources");
    }
    if let Some(transform) = config.get("subject_transform").and_then(Value::as_object) {
        let source = transform.get("src").and_then(Value::as_str).unwrap_or("");
        let destination = transform.get("dest").and_then(Value::as_str).unwrap_or("");
        if !source.is_empty() && !js_is_valid_subject(source) {
            return Err(js_error(
                kind,
                400,
                10155,
                &format!("stream transform source: invalid subject {source}"),
            ));
        }
        if let Some(error) = js_validate_mapping(source, destination) {
            return Err(js_error(
                kind,
                400,
                10156,
                &format!("stream transform: {error}"),
            ));
        }
    }
    let transform_pair = config
        .get("subject_transform")
        .and_then(Value::as_object)
        .map(|transform| {
            (
                transform
                    .get("src")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
                transform
                    .get("dest")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
            )
        });
    if let Some(republish) = config.get_mut("republish").and_then(Value::as_object_mut) {
        let mut source = republish
            .get("src")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let mut destination = republish
            .get("dest")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if source.is_empty() {
            if pedantic {
                return Err(js_error(
                    kind,
                    400,
                    10157,
                    "pedantic mode: republish source can not be empty",
                ));
            }
            source = ">".to_owned();
        }
        if destination == ">" && source == ">" {
            if let Some((transform_source, transform_destination)) = &transform_pair {
                if subjects.len() == 1 && transform_source == &subjects[0] {
                    if pedantic {
                        return Err(js_error(
                            kind,
                            400,
                            10157,
                            "pedantic mode: implicit republish based on subject transform",
                        ));
                    }
                    source = transform_destination.clone();
                    destination = transform_destination.clone();
                }
            }
        }
        for subject in &subjects {
            if js_subjects_collide(&destination, subject) {
                return Err(js_error(
                    kind,
                    500,
                    10052,
                    "stream configuration for republish destination forms a cycle",
                ));
            }
        }
        if js_new_subject_transform_error(&source, &destination).is_some() {
            return Err(js_error(
                kind,
                500,
                10052,
                &format!(
                    "stream configuration for republish with transform from '{source}' to '{destination}' not valid"
                ),
            ));
        }
        republish.insert("src".to_owned(), Value::String(source));
        republish.insert("dest".to_owned(), Value::String(destination));
    }
    if config.get("placement").is_some_and(Value::is_null) {
        config.remove("placement");
    }
    let mut remove_placement = false;
    let mut placement_tags_is_array = false;
    if let Some(placement) = config.get_mut("placement").and_then(Value::as_object_mut) {
        for field in ["cluster", "preferred"] {
            let remove = placement
                .get(field)
                .is_some_and(|value| value.is_null() || value.as_str() == Some(""));
            if remove {
                placement.remove(field);
            }
        }
        let remove_tags = match placement.get("tags") {
            None => false,
            Some(Value::Null) => true,
            Some(Value::Array(items)) => {
                placement_tags_is_array = true;
                items.is_empty()
            }
            Some(_) => false,
        };
        if remove_tags {
            placement.remove("tags");
        }
        if placement.is_empty() && !placement_tags_is_array {
            remove_placement = true;
        }
    }
    if remove_placement {
        config.remove("placement");
    }
    if config
        .get("placement")
        .and_then(Value::as_object)
        .and_then(|placement| placement.get("preferred"))
        .is_some_and(|preferred| preferred.as_str().is_some_and(|value| !value.is_empty()))
    {
        return Err(js_error(
            kind,
            500,
            10052,
            "preferred server not permitted in placement",
        ));
    }
    if config.get("consumer_limits").is_some_and(Value::is_null) {
        config.insert("consumer_limits".into(), serde_json::json!({}));
    }
    // The official nats-rs client serializes its typed stream Config with
    // zero-valued i64/i32 limits for fields left at Default. Upstream treats
    // those zero limits as unlimited (-1) and normalizes num_replicas=0 to the
    // single-node default of 1 on CREATE.
    for key in [
        "max_consumers",
        "max_msgs",
        "max_bytes",
        "max_msgs_per_subject",
        "max_msg_size",
    ] {
        if config.get(key).and_then(Value::as_i64) == Some(0) {
            config.insert(key.to_owned(), serde_json::json!(-1));
        }
    }
    if config.get("num_replicas").and_then(Value::as_i64) == Some(0) {
        config.insert("num_replicas".into(), serde_json::json!(1));
    }
    if config
        .get("num_replicas")
        .and_then(Value::as_i64)
        .is_some_and(|replicas| replicas > 1)
    {
        return Err(js_error(
            kind,
            500,
            10074,
            "replicas > 1 not supported in non-clustered mode",
        ));
    }
    if config
        .get("duplicate_window")
        .is_none_or(|value| value.is_null() || value.as_u64() == Some(0))
    {
        let has_mirror_source = config.get("mirror").is_some_and(Value::is_object)
            || config
                .get("sources")
                .and_then(Value::as_array)
                .is_some_and(|items| !items.is_empty());
        if has_mirror_source {
            config.remove("duplicate_window");
        } else {
            let max_age = config.get("max_age").and_then(Value::as_u64).unwrap_or(0);
            let duplicate_window = if max_age > 0 {
                max_age.min(120_000_000_000)
            } else {
                120_000_000_000
            };
            config.insert(
                "duplicate_window".into(),
                serde_json::json!(duplicate_window),
            );
        }
    }
    if config
        .get("first_seq")
        .is_some_and(|value| value.is_null() || value.as_u64() == Some(0))
    {
        config.remove("first_seq");
    }
    let required_level = js_required_api_level(&config);
    let metadata = config
        .entry("metadata".to_owned())
        .or_insert_with(|| serde_json::json!({}));
    if !metadata.is_object() {
        *metadata = serde_json::json!({});
    }
    if let Some(metadata) = metadata.as_object_mut() {
        metadata.insert("_nats.level".into(), Value::String("5".into()));
        metadata.insert(
            "_nats.req.level".into(),
            Value::String(required_level.into()),
        );
        metadata.insert(
            "_nats.ver".into(),
            Value::String(TARGET_NATS_VERSION.to_owned()),
        );
    }
    Ok((Value::Object(config), subjects))
}

fn js_mirror_backfill(
    mirror_stream: &mut JsStream,
    origin: &JsStream,
    mirror: &serde_json::Map<String, Value>,
) {
    let opt_start_seq = mirror
        .get("opt_start_seq")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let opt_start_time = mirror
        .get("opt_start_time")
        .and_then(Value::as_str)
        .and_then(|value| {
            time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).ok()
        });
    let filter = mirror
        .get("filter_subject")
        .and_then(Value::as_str)
        .filter(|filter| !filter.is_empty());
    let transforms: Vec<(String, String)> = mirror
        .get("subject_transforms")
        .and_then(Value::as_array)
        .map(|transforms| {
            transforms
                .iter()
                .filter_map(|transform| {
                    Some((
                        transform.get("src")?.as_str()?.to_owned(),
                        transform.get("dest")?.as_str()?.to_owned(),
                    ))
                })
                .collect()
        })
        .unwrap_or_default();
    for message in origin.messages.values() {
        if opt_start_seq > 0 && message.seq < opt_start_seq {
            continue;
        }
        if let Some(start_time) = opt_start_time {
            let Ok(message_time) = time::OffsetDateTime::parse(
                &message.time,
                &time::format_description::well_known::Rfc3339,
            ) else {
                continue;
            };
            if message_time < start_time {
                continue;
            }
        }
        if let Some(filter) = filter {
            if !subject_matches_filter(&message.subject, filter) {
                continue;
            }
        }
        let mut subject = message.subject.clone();
        if !transforms.is_empty() {
            let mut matched = false;
            for (source, destination) in &transforms {
                if let Some(transformed) =
                    js_transform_subject(source, destination, &message.subject)
                {
                    subject = transformed;
                    matched = true;
                    break;
                }
            }
            if !matched {
                continue;
            }
        }
        let seq = message.seq;
        if seq < mirror_stream.next_seq {
            continue;
        }
        mirror_stream.next_seq = seq.saturating_add(1);
        mirror_stream.messages.insert(
            seq,
            JsMessage {
                subject,
                seq,
                data: message.data.clone(),
                headers: message.headers.clone(),
                time: message.time.clone(),
                published_at: message.published_at,
            },
        );
    }
    if mirror_stream.messages.is_empty() {
        return;
    }
    js_trim_stream_limits(mirror_stream);
    if let Some((first_seq, first_message)) = mirror_stream.messages.iter().next() {
        mirror_stream.first_seq = *first_seq;
        mirror_stream.first_ts = Some(first_message.time.clone());
        mirror_stream.last_seq = *mirror_stream.messages.keys().last().unwrap_or(first_seq);
        mirror_stream.last_ts = mirror_stream
            .messages
            .values()
            .last()
            .map(|message| message.time.clone());
    } else {
        mirror_stream.first_seq = mirror_stream.next_seq;
        mirror_stream.first_ts = None;
        mirror_stream.last_seq = mirror_stream.next_seq.saturating_sub(1);
    }
}

fn js_trim_stream_limits(stream: &mut JsStream) {
    let max_per_subject = stream
        .config
        .get("max_msgs_per_subject")
        .and_then(Value::as_i64)
        .unwrap_or(-1);
    if max_per_subject > 0 {
        let subjects: Vec<String> = stream
            .messages
            .values()
            .map(|message| message.subject.clone())
            .collect();
        for subject in subjects {
            loop {
                let matching: Vec<u64> = stream
                    .messages
                    .values()
                    .filter(|message| message.subject == subject)
                    .map(|message| message.seq)
                    .collect();
                if matching.len() <= max_per_subject as usize {
                    break;
                }
                if let Some(oldest) = matching.first().copied() {
                    if let Some(removed) = stream.messages.remove(&oldest) {
                        js_terminate_pending_for_removed_message(stream, oldest, &removed.subject);
                    }
                } else {
                    break;
                }
            }
        }
    }
    let max_msgs = stream
        .config
        .get("max_msgs")
        .and_then(Value::as_i64)
        .unwrap_or(-1);
    if max_msgs >= 0 {
        while stream.messages.len() as i64 > max_msgs {
            let Some(oldest) = stream.messages.keys().next().copied() else {
                break;
            };
            if let Some(removed) = stream.messages.remove(&oldest) {
                js_terminate_pending_for_removed_message(stream, oldest, &removed.subject);
            }
        }
    }
    let max_bytes = stream
        .config
        .get("max_bytes")
        .and_then(Value::as_i64)
        .unwrap_or(-1);
    if max_bytes >= 0 {
        let storage = stream
            .config
            .get("storage")
            .and_then(Value::as_str)
            .unwrap_or("memory")
            .to_owned();
        let mut total_bytes: u64 = stream
            .messages
            .values()
            .map(|message| {
                js_storage_record_size(
                    &storage,
                    &message.subject,
                    message.headers.as_deref(),
                    &message.data,
                )
            })
            .sum();
        while total_bytes > max_bytes as u64 {
            let Some(oldest) = stream.messages.keys().next().copied() else {
                break;
            };
            let Some(removed) = stream.messages.remove(&oldest) else {
                break;
            };
            js_terminate_pending_for_removed_message(stream, oldest, &removed.subject);
            total_bytes = total_bytes.saturating_sub(js_storage_record_size(
                &storage,
                &removed.subject,
                removed.headers.as_deref(),
                &removed.data,
            ));
        }
    }
}

fn js_mirror_copy_message(
    stream: &mut JsStream,
    origin_name: &str,
    subject: &str,
    headers: Option<&[u8]>,
    payload: &[u8],
    time: &str,
    origin_seq: u64,
) -> Option<String> {
    let mirror = stream.config.get("mirror").and_then(Value::as_object)?;
    if mirror.get("external").is_some_and(Value::is_object) {
        return None;
    }
    if mirror.get("name").and_then(Value::as_str) != Some(origin_name) {
        return None;
    }
    if let Some(filter) = mirror
        .get("filter_subject")
        .and_then(Value::as_str)
        .filter(|filter| !filter.is_empty())
    {
        if !subject_matches_filter(subject, filter) {
            return None;
        }
    }
    let mut target_subject = subject.to_owned();
    if let Some(transforms) = mirror.get("subject_transforms").and_then(Value::as_array) {
        if !transforms.is_empty() {
            let mut matched = false;
            for transform in transforms {
                let (Some(source), Some(destination)) = (
                    transform.get("src").and_then(Value::as_str),
                    transform.get("dest").and_then(Value::as_str),
                ) else {
                    continue;
                };
                if let Some(transformed) = js_transform_subject(source, destination, subject) {
                    target_subject = transformed;
                    matched = true;
                    break;
                }
            }
            if !matched {
                return None;
            }
        }
    }
    if origin_seq < stream.next_seq {
        return None;
    }
    let seq = origin_seq;
    stream.next_seq = origin_seq.saturating_add(1);
    stream.messages.insert(
        seq,
        JsMessage {
            subject: target_subject.clone(),
            seq,
            data: payload.to_vec(),
            headers: headers.map(ToOwned::to_owned),
            time: time.to_owned(),
            published_at: tokio::time::Instant::now(),
        },
    );
    stream.last_seq = seq;
    stream.last_ts = Some(time.to_owned());
    js_trim_stream_limits(stream);
    if let Some((first_seq, first_message)) = stream.messages.iter().next() {
        stream.first_seq = *first_seq;
        stream.first_ts = Some(first_message.time.clone());
    } else {
        stream.first_seq = stream.last_seq.saturating_add(1);
        stream.first_ts = None;
    }
    Some(target_subject)
}

#[derive(Clone)]
struct JsMirrorQueueItem {
    source: String,
    subject: String,
    headers: Option<Vec<u8>>,
    payload: Vec<u8>,
    time: String,
    seq: u64,
}

fn js_propagate_mirrors(
    state: &mut State,
    origin: &str,
    subject: &str,
    headers: Option<&[u8]>,
    payload: &[u8],
    time: &str,
    origin_seq: u64,
) {
    let mut queue: Vec<JsMirrorQueueItem> = vec![JsMirrorQueueItem {
        source: origin.to_owned(),
        subject: subject.to_owned(),
        headers: headers.map(ToOwned::to_owned),
        payload: payload.to_vec(),
        time: time.to_owned(),
        seq: origin_seq,
    }];
    let mut processed = 0usize;
    let mut visited: Vec<String> = vec![origin.to_owned()];
    while processed < queue.len() && processed < 64 {
        let JsMirrorQueueItem {
            source,
            subject: source_subject,
            headers,
            payload,
            time,
            seq,
        } = queue[processed].clone();
        processed += 1;
        let targets: Vec<String> = state
            .js_streams
            .iter()
            .filter(|(_, stream)| {
                stream
                    .config
                    .get("mirror")
                    .and_then(Value::as_object)
                    .is_some_and(|mirror| {
                        !mirror.get("external").is_some_and(Value::is_object)
                            && mirror.get("name").and_then(Value::as_str) == Some(source.as_str())
                    })
            })
            .map(|(name, _)| name.clone())
            .collect();
        for target in targets {
            if visited.contains(&target) {
                continue;
            }
            let copied = state.js_streams.get_mut(&target).and_then(|stream| {
                let copied = js_mirror_copy_message(
                    stream,
                    &source,
                    &source_subject,
                    headers.as_deref(),
                    &payload,
                    &time,
                    seq,
                )?;
                stream.mirror_last_active = Some(tokio::time::Instant::now());
                Some(copied)
            });
            if let Some(copied_subject) = copied {
                visited.push(target.clone());
                js_push_new_messages(state, &target, &copied_subject);
                js_service_pull_waiters_for_stream(state, &target);
                queue.push(JsMirrorQueueItem {
                    source: target,
                    subject: copied_subject,
                    headers: headers.clone(),
                    payload: payload.clone(),
                    time: time.clone(),
                    seq,
                });
            }
        }
    }
}

fn js_stream_source_active_ns(stream: &JsStream) -> i64 {
    let Ok(created) = time::OffsetDateTime::parse(
        &stream.created,
        &time::format_description::well_known::Rfc3339,
    ) else {
        return -1;
    };
    let elapsed = time::OffsetDateTime::now_utc() - created;
    i64::try_from(elapsed.whole_nanoseconds())
        .unwrap_or(i64::MAX)
        .max(0)
}

fn js_stream_source_external(external: &Value) -> Option<Value> {
    let external = external.as_object()?;
    Some(serde_json::json!({
        "api": external.get("api").and_then(Value::as_str).unwrap_or(""),
        "deliver": external.get("deliver").and_then(Value::as_str).unwrap_or(""),
    }))
}

fn js_go_hash8(value: &str) -> String {
    const DIGITS: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    Sha256::digest(value.as_bytes())
        .iter()
        .take(8)
        .map(|byte| DIGITS[(*byte as usize) % 62] as char)
        .collect()
}

fn js_source_output_subject(source: &Value, subject: &str) -> Option<String> {
    if let Some(filter) = source
        .get("filter_subject")
        .and_then(Value::as_str)
        .filter(|filter| !filter.is_empty())
    {
        return subject_matches_filter(subject, filter).then(|| subject.to_owned());
    }
    if let Some(transforms) = source
        .get("subject_transforms")
        .and_then(Value::as_array)
        .filter(|transforms| !transforms.is_empty())
    {
        for transform in transforms {
            let (Some(src), Some(dest)) = (
                transform.get("src").and_then(Value::as_str),
                transform.get("dest").and_then(Value::as_str),
            ) else {
                continue;
            };
            if let Some(transformed) = js_transform_subject(src, dest, subject) {
                return Some(transformed);
            }
        }
        return None;
    }
    Some(subject.to_owned())
}

fn js_source_header_value(
    origin_name: &str,
    origin_seq: u64,
    source: &Value,
    orig_subject: &str,
    ident: &str,
) -> String {
    let filter = source
        .get("filter_subject")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty());
    let transforms = source
        .get("subject_transforms")
        .and_then(Value::as_array)
        .filter(|value| !value.is_empty());
    let (src_field, dest_field) = if let Some(transforms) = transforms {
        let sources: Vec<&str> = transforms
            .iter()
            .map(|transform| {
                transform
                    .get("src")
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                    .unwrap_or(">")
            })
            .collect();
        let destinations: Vec<&str> = transforms
            .iter()
            .map(|transform| {
                transform
                    .get("dest")
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                    .unwrap_or(">")
            })
            .collect();
        (sources.join("\u{000c}"), destinations.join("\u{000c}"))
    } else {
        (filter.unwrap_or(">").to_owned(), ">".to_owned())
    };
    let mut value = format!("{origin_name} {origin_seq} {src_field} {dest_field} {orig_subject}");
    if !ident.is_empty() {
        value.push(' ');
        value.push_str(ident);
    }
    value
}

fn js_source_storage_headers(
    headers: Option<&[u8]>,
    origin_name: &str,
    origin_seq: u64,
    source: &Value,
    orig_subject: &str,
    ident: &str,
) -> Vec<u8> {
    let stripped = if headers.is_some() {
        let without_source = js_remove_header(headers, "Nats-Stream-Source");
        let without_expected =
            js_remove_headers_with_prefix(without_source.as_deref(), "Nats-Expected-");
        js_remove_headers_with_prefix(without_expected.as_deref(), "Nats-Batch-")
    } else {
        None
    };
    let value = js_source_header_value(origin_name, origin_seq, source, orig_subject, ident);
    js_set_header(stripped.as_deref(), "Nats-Stream-Source", &value)
}

#[allow(clippy::too_many_arguments)]
fn js_source_store_message(
    stream: &mut JsStream,
    source: &Value,
    origin_name: &str,
    origin_seq: u64,
    ident: &str,
    subject: &str,
    headers: Option<&[u8]>,
    payload: &[u8],
    time: &str,
) -> Option<String> {
    let stored_subject = js_source_output_subject(source, subject)?;
    let stored_headers =
        js_source_storage_headers(headers, origin_name, origin_seq, source, subject, ident);
    let seq = stream.next_seq;
    stream.next_seq = stream.next_seq.saturating_add(1);
    stream.messages.insert(
        seq,
        JsMessage {
            subject: stored_subject.clone(),
            seq,
            data: payload.to_vec(),
            headers: Some(stored_headers),
            time: time.to_owned(),
            published_at: tokio::time::Instant::now(),
        },
    );
    stream.last_seq = seq;
    stream.last_ts = Some(time.to_owned());
    stream.source_seq.insert(origin_name.to_owned(), origin_seq);
    js_trim_stream_limits(stream);
    if let Some((first_seq, first_message)) = stream.messages.iter().next() {
        stream.first_seq = *first_seq;
        stream.first_ts = Some(first_message.time.clone());
    } else {
        stream.first_seq = stream.last_seq.saturating_add(1);
        stream.first_ts = None;
    }
    Some(stored_subject)
}

fn js_source_backfill(stream: &mut JsStream, origin: &JsStream, source: &Value) {
    let Some(origin_name) = source.get("name").and_then(Value::as_str) else {
        return;
    };
    let ident = js_go_hash8(&origin.created);
    let opt_start_seq = source
        .get("opt_start_seq")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let opt_start_time = source
        .get("opt_start_time")
        .and_then(Value::as_str)
        .and_then(|value| {
            time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).ok()
        });
    for message in origin.messages.values() {
        if opt_start_seq > 0 && message.seq < opt_start_seq {
            continue;
        }
        if let Some(start_time) = opt_start_time {
            let Ok(message_time) = time::OffsetDateTime::parse(
                &message.time,
                &time::format_description::well_known::Rfc3339,
            ) else {
                continue;
            };
            if message_time < start_time {
                continue;
            }
        }
        let now = js_now();
        js_source_store_message(
            stream,
            source,
            origin_name,
            message.seq,
            &ident,
            &message.subject,
            message.headers.as_deref(),
            &message.data,
            &now,
        );
    }
}

fn js_propagate_sources(
    state: &mut State,
    origin: &str,
    subject: &str,
    headers: Option<&[u8]>,
    payload: &[u8],
    origin_seq: u64,
) {
    let Some(ident) = state
        .js_streams
        .get(origin)
        .map(|stream| js_go_hash8(&stream.created))
    else {
        return;
    };
    let targets: Vec<String> = state
        .js_streams
        .iter()
        .filter(|(_, stream)| {
            stream
                .config
                .get("sources")
                .and_then(Value::as_array)
                .is_some_and(|sources| {
                    sources.iter().any(|source| {
                        source.get("name").and_then(Value::as_str) == Some(origin)
                            && !source.get("external").is_some_and(Value::is_object)
                            && !source.get("consumer").is_some_and(Value::is_object)
                    })
                })
        })
        .map(|(name, _)| name.clone())
        .collect();
    for target in targets {
        let now = js_now();
        let stored = state.js_streams.get_mut(&target).and_then(|stream| {
            let sources = stream
                .config
                .get("sources")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            for source in sources {
                if source.get("name").and_then(Value::as_str) != Some(origin)
                    || source.get("external").is_some_and(Value::is_object)
                    || source.get("consumer").is_some_and(Value::is_object)
                {
                    continue;
                }
                if let Some(stored_subject) = js_source_store_message(
                    stream, &source, origin, origin_seq, &ident, subject, headers, payload, &now,
                ) {
                    return Some(stored_subject);
                }
            }
            None
        });
        if let Some(stored_subject) = stored {
            js_push_new_messages(state, &target, &stored_subject);
            js_service_pull_waiters_for_stream(state, &target);
        }
    }
}

fn js_mirror_active_ns(stream: &JsStream) -> i64 {
    match (stream.mirror_last_active, stream.mirror_activity_origin) {
        (Some(last_active), Some(origin)) => {
            let since_last = last_active.elapsed().as_nanos();
            let heartbeat_phase = origin.elapsed().as_nanos() % 1_000_000_000;
            i64::try_from(since_last.min(heartbeat_phase)).unwrap_or(i64::MAX)
        }
        _ => -1,
    }
}

fn js_stream_source_status(stream: &JsStream, source: &Value, mirror: bool) -> Value {
    let mut status = serde_json::Map::new();
    status.insert(
        "name".into(),
        source.get("name").cloned().unwrap_or(Value::Null),
    );
    status.insert("lag".into(), serde_json::json!(0));
    status.insert(
        "active".into(),
        serde_json::json!(if mirror {
            js_mirror_active_ns(stream)
        } else {
            js_stream_source_active_ns(stream)
        }),
    );
    if !mirror {
        if let Some(seq) = source
            .get("name")
            .and_then(Value::as_str)
            .and_then(|name| stream.source_seq.get(name))
            .copied()
            .filter(|seq| *seq > 0)
        {
            status.insert("seq".into(), serde_json::json!(seq));
        }
    }
    if let Some(filter) = source
        .get("filter_subject")
        .and_then(Value::as_str)
        .filter(|filter| !filter.is_empty())
    {
        status.insert("filter_subject".into(), Value::String(filter.to_owned()));
    }
    if let Some(transforms) = source
        .get("subject_transforms")
        .and_then(Value::as_array)
        .filter(|transforms| !transforms.is_empty())
    {
        let transforms = transforms
            .iter()
            .map(|transform| {
                serde_json::json!({
                    "src": transform.get("src").cloned().unwrap_or(Value::Null),
                    "dest": transform.get("dest").cloned().unwrap_or(Value::Null),
                })
            })
            .collect();
        status.insert("subject_transforms".into(), Value::Array(transforms));
    }
    if let Some(external) = source.get("external").and_then(js_stream_source_external) {
        status.insert("external".into(), external);
    }
    Value::Object(status)
}

fn js_stream_info(shared: &ServerShared, stream: &JsStream, include_created: bool) -> Value {
    let mut value = serde_json::json!({
        "type": "io.nats.jetstream.api.v1.stream_info_response",
        "total": 0,
        "offset": 0,
        "limit": 0,
        "config": stream.config,
        "created": stream.created,
        "state": js_state(stream),
        "cluster": {"leader": shared.server_name},
        "ts": js_now(),
    });
    if include_created && !shared.config.jetstream_domain.is_empty() {
        value["domain"] = Value::String(shared.config.jetstream_domain.clone());
    }
    if let Some(mirror) = stream
        .config
        .get("mirror")
        .filter(|mirror| mirror.is_object())
    {
        value["mirror"] = js_stream_source_status(stream, mirror, true);
    }
    if let Some(sources) = stream
        .config
        .get("sources")
        .and_then(Value::as_array)
        .filter(|sources| !sources.is_empty())
    {
        value["sources"] = Value::Array(
            sources
                .iter()
                .filter(|source| source.is_object())
                .map(|source| js_stream_source_status(stream, source, false))
                .collect(),
        );
    }
    if !include_created {
        value["type"] = Value::String("io.nats.jetstream.api.v1.stream_create_response".into());
        value["did_create"] = Value::Bool(true);
        value.as_object_mut().unwrap().remove("total");
        value.as_object_mut().unwrap().remove("offset");
        value.as_object_mut().unwrap().remove("limit");
        value.as_object_mut().unwrap().remove("cluster");
    }
    value
}

fn js_stream_info_with_request(
    shared: &ServerShared,
    stream: &JsStream,
    request: &JsStreamInfoRequest,
) -> Value {
    let mut value = js_stream_info(shared, stream, true);
    if request.deleted_details {
        let mut deleted = Vec::new();
        if stream.first_seq > 0 && stream.last_seq >= stream.first_seq {
            for seq in stream.first_seq..=stream.last_seq {
                if !stream.messages.contains_key(&seq) {
                    deleted.push(seq);
                }
            }
        }
        if !deleted.is_empty() {
            value["state"]["deleted"] = serde_json::json!(deleted);
        }
    }
    if let Some(filter) = request.subjects_filter.as_deref() {
        let mut counts: BTreeMap<String, u64> = BTreeMap::new();
        for message in stream.messages.values() {
            if subject_matches_filter(&message.subject, filter) {
                *counts.entry(message.subject.clone()).or_insert(0) += 1;
            }
        }
        if !counts.is_empty() {
            let total = counts.len();
            let requested_offset = usize::try_from(request.offset.max(0)).unwrap_or(usize::MAX);
            value["total"] = serde_json::json!(total);
            value["offset"] = serde_json::json!(requested_offset);
            value["limit"] = serde_json::json!(100_000usize);
            let start = requested_offset.min(total);
            let end = start.saturating_add(100_000).min(total);
            if end > start {
                let page: BTreeMap<&str, u64> = counts
                    .iter()
                    .skip(start)
                    .take(end - start)
                    .map(|(subject, count)| (subject.as_str(), *count))
                    .collect();
                value["state"]["subjects"] = serde_json::json!(page);
            }
        }
    }
    value
}

fn js_stream_info_error(code: i64, err_code: i64, description: &str) -> Vec<u8> {
    serde_json::json!({
        "type": "io.nats.jetstream.api.v1.stream_info_response",
        "error": {
            "code": code,
            "err_code": err_code,
            "description": description,
        },
        "total": 0,
        "offset": 0,
        "limit": 0,
    })
    .to_string()
    .into_bytes()
}

#[derive(Default)]
struct JsStreamInfoRequest {
    offset: i64,
    deleted_details: bool,
    subjects_filter: Option<String>,
}

fn js_parse_stream_info_request(
    payload: &[u8],
    strict: bool,
) -> Result<JsStreamInfoRequest, (i64, i64, String)> {
    if !js_is_json_object_or_array(payload) {
        return Ok(JsStreamInfoRequest::default());
    }
    let value: Value = match serde_json::from_slice(payload) {
        Ok(value) => value,
        Err(error) => {
            let detail = if strict && error.is_eof() {
                "unexpected EOF".to_owned()
            } else {
                js_go_json_syntax_error_detail(payload, &error)
                    .unwrap_or_else(|| "invalid JSON".to_owned())
            };
            return Err((400, 10025, format!("invalid JSON: {detail}")));
        }
    };
    if strict {
        if let Ok(ordered) = serde_json::from_slice::<JsOrderedJsonObject>(payload) {
            for (key, _) in ordered.0 {
                if !["offset", "deleted_details", "subjects_filter"]
                    .iter()
                    .any(|known| key.eq_ignore_ascii_case(known))
                {
                    return Err((
                        400,
                        10025,
                        format!("invalid JSON: json: unknown field \"{key}\""),
                    ));
                }
            }
        }
    }
    let Value::Object(map) = &value else {
        return Err((
            400,
            10025,
            format!(
                "invalid JSON: json: cannot unmarshal {} into Go value of type server.JSApiStreamInfoRequest",
                js_json_go_kind(&value)
            ),
        ));
    };
    let field = |name: &str| {
        map.iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value)
    };
    let offset = match field("offset") {
        None | Some(Value::Null) => 0,
        Some(Value::Number(number)) => number.as_i64().ok_or_else(|| {
            (
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal number {number} into Go struct field JSApiStreamInfoRequest.offset of type int"
                ),
            )
        })?,
        Some(other) => {
            return Err((
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field JSApiStreamInfoRequest.offset of type int",
                    js_json_go_kind(other)
                ),
            ));
        }
    };
    let deleted_details = match field("deleted_details") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(other) => {
            return Err((
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field JSApiStreamInfoRequest.deleted_details of type bool",
                    js_json_go_kind(other)
                ),
            ));
        }
    };
    let subjects_filter = match field("subjects_filter") {
        None | Some(Value::Null) => None,
        Some(Value::String(value)) => (!value.is_empty()).then(|| value.clone()),
        Some(other) => {
            return Err((
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field JSApiStreamInfoRequest.subjects_filter of type string",
                    js_json_go_kind(other)
                ),
            ));
        }
    };
    Ok(JsStreamInfoRequest {
        offset,
        deleted_details,
        subjects_filter,
    })
}

fn js_find_message<'a>(stream: &'a JsStream, request: &Value) -> Option<&'a JsMessage> {
    if let Some(next_subject) = request
        .get("next_by_subj")
        .and_then(Value::as_str)
        .filter(|subject| !subject.is_empty())
    {
        let start = request.get("seq").and_then(Value::as_u64).unwrap_or(0);
        return stream.messages.values().find(|message| {
            message.seq >= start && subject_matches_filter(&message.subject, next_subject)
        });
    }
    if let Some(seq) = request
        .get("seq")
        .and_then(Value::as_u64)
        .filter(|seq| *seq > 0)
    {
        return stream.messages.get(&seq);
    }
    if let Some(subject) = request.get("last_by_subj").and_then(Value::as_str) {
        return stream
            .messages
            .values()
            .rev()
            .find(|message| message.subject == subject);
    }
    None
}

fn js_stream_list_item(shared: &ServerShared, stream: &JsStream) -> Value {
    let mut item = js_stream_info(shared, stream, true);
    if let Some(object) = item.as_object_mut() {
        for key in ["type", "total", "offset", "limit", "cluster"] {
            object.remove(key);
        }
    }
    if let Some(config) = item.get_mut("config").and_then(Value::as_object_mut) {
        let required_level = if config
            .get("allow_msg_ttl")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            "1"
        } else {
            "0"
        };
        config.insert(
            "metadata".into(),
            serde_json::json!({"_nats.req.level": required_level}),
        );
    }
    item
}

fn js_valid_priority_group_name(group: &str) -> bool {
    !group.is_empty()
        && group.len() <= 16
        && group
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'/' | b'='))
}

#[cfg(test)]
fn js_parse_consumer_config(
    subject_name: &str,
    subject_filter: Option<&str>,
    payload: &[u8],
) -> Result<(Value, String), Vec<u8>> {
    js_parse_consumer_config_with_limits(
        subject_name,
        subject_filter,
        payload,
        JsConsumerLimitContext::default(),
    )
}

#[derive(Clone, Default)]
struct JsConsumerLimitContext {
    server_max_ack_pending: i64,
    server_max_request_batch: i64,
    stream_max_ack_pending: i64,
    stream_inactive_threshold: u64,
    stream_subjects: Vec<String>,
    api_consumer_name: Option<String>,
    api_subject_stream: Option<String>,
    strict: bool,
    api_durable_route: bool,
    api_legacy_ephemeral: bool,
}

fn js_is_valid_asset_name(name: &str) -> bool {
    !name.is_empty()
        && !name.chars().any(|ch| {
            matches!(
                ch,
                ' ' | '\t' | '\r' | '\n' | '\u{000c}' | '.' | '*' | '>' | '\\' | '/'
            )
        })
}

fn js_parse_consumer_config_with_limits(
    subject_name: &str,
    subject_filter: Option<&str>,
    payload: &[u8],
    limits: JsConsumerLimitContext,
) -> Result<(Value, String), Vec<u8>> {
    let kind = "consumer_create_response";
    // Upstream decodes CreateConsumerRequest with encoding/json: an empty body
    // is treated as an empty request, a top-level null is a no-op and other
    // top-level values fail decoding. Non-strict mode falls back to
    // json.Unmarshal, so syntax errors use Go's raw messages.
    let request: Value = if payload.is_empty() {
        serde_json::json!({})
    } else {
        match serde_json::from_slice::<Value>(payload) {
            Ok(Value::Null) => serde_json::json!({}),
            Ok(Value::Object(map)) => Value::Object(map),
            Ok(other) => {
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!(
                        "invalid JSON: json: cannot unmarshal {} into Go value of type server.CreateConsumerRequest",
                        js_json_go_kind(&other)
                    ),
                ));
            }
            Err(error) => {
                let detail = if limits.strict && error.is_eof() {
                    "unexpected EOF".to_owned()
                } else {
                    let mut detail = js_go_json_syntax_error_detail(payload, &error)
                        .unwrap_or_else(|| "invalid JSON".to_owned());
                    if limits.strict {
                        if let Some(offset) = js_json_error_offset(payload, &error) {
                            if detail.ends_with("after top-level value") {
                                let invalid = js_json_error_byte(payload, &error)
                                    .map(js_go_invalid_character)
                                    .unwrap_or_else(|| "unknown".to_owned());
                                detail = format!(
                                    "invalid character {invalid} looking for beginning of value at offset {offset}"
                                );
                            } else if detail.starts_with("invalid character") {
                                detail = format!("{detail} at offset {offset}");
                            }
                        }
                    }
                    detail
                };
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!("invalid JSON: {detail}"),
                ));
            }
        }
    };
    if limits.strict {
        if let Some(field) = js_consumer_create_unknown_field(payload) {
            return Err(js_error(
                kind,
                400,
                10025,
                &format!("invalid JSON: json: unknown field \"{field}\""),
            ));
        }
    }
    let stream_name = match request.get("stream_name") {
        None | Some(Value::Null) => "",
        Some(Value::String(value)) => value.as_str(),
        Some(other) => {
            return Err(js_error(
                kind,
                400,
                10025,
                &format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field CreateConsumerRequest.stream_name of type string",
                    js_json_go_kind(other)
                ),
            ));
        }
    };
    if let Some(subject_stream) = limits.api_subject_stream.as_deref() {
        if stream_name != subject_stream {
            return Err(js_error(
                kind,
                400,
                10056,
                "stream name in subject does not match request",
            ));
        }
    }
    let config_value = match request.get("config") {
        None | Some(Value::Null) => serde_json::json!({}),
        Some(Value::Object(map)) => Value::Object(map.clone()),
        Some(other) => {
            return Err(js_error(
                kind,
                400,
                10025,
                &format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field CreateConsumerRequest.config of type server.ConsumerConfig",
                    js_json_go_kind(other)
                ),
            ));
        }
    };
    let Value::Object(mut config) = config_value else {
        unreachable!("config is always an object after CreateConsumerRequest decoding");
    };
    // Enum values in upstream are decoded by custom UnmarshalJSON methods that
    // switch on the raw JSON bytes, so escapes such as "\u0063reate" are not
    // accepted (even though they decode to the same string). Keep the raw
    // request/config values for enum validation and error text.
    let raw_request = serde_json::from_slice::<JsOrderedJsonObject>(payload).ok();
    let raw_config = raw_request.as_ref().and_then(|ordered| {
        js_ordered_raw_value(&ordered.0, "config")
            .and_then(|raw| serde_json::from_str::<JsOrderedJsonObject>(raw).ok())
    });
    if let Some(raw_config) = raw_config.as_ref() {
        if let Some(error) = js_validate_consumer_config_types(raw_config) {
            return Err(js_error(
                kind,
                400,
                10025,
                &format!("invalid JSON: {error}"),
            ));
        }
    }
    if let Some(pedantic) = request.get("pedantic") {
        if !matches!(pedantic, Value::Null | Value::Bool(_)) {
            return Err(js_error(
                kind,
                400,
                10025,
                &format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field CreateConsumerRequest.pedantic of type bool",
                    js_json_go_kind(pedantic)
                ),
            ));
        }
    }
    // Upstream ConsumerAction.UnmarshalJSON accepts only the raw JSON values
    // `""`, `"create"` and `"update"`; every other raw value (including escaped
    // spellings that decode to one of these strings) fails with 10025.
    let raw_actions: Vec<&str> = raw_request
        .as_ref()
        .map(|ordered| {
            ordered
                .0
                .iter()
                .filter(|(name, _)| name.eq_ignore_ascii_case("action"))
                .map(|(_, raw)| raw.get())
                .collect()
        })
        .unwrap_or_default();
    if let Some(raw) = raw_actions
        .iter()
        .find(|raw| !matches!(**raw, r#""""# | r#""create""# | r#""update""#))
    {
        return Err(js_error(
            kind,
            400,
            10025,
            &format!("invalid JSON: unknown consumer action: {raw}"),
        ));
    }
    if raw_actions.is_empty() {
        if let Some(action) = request.get("action") {
            let raw = serde_json::to_string(action).unwrap_or_default();
            if !matches!(raw.as_str(), r#""""# | r#""create""# | r#""update""#) {
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!("invalid JSON: unknown consumer action: {raw}"),
                ));
            }
        }
    }
    // Upstream AckPolicy/ReplayPolicy have custom JSON unmarshalers that
    // reject any value outside their enums before checkConsumerCfg runs.
    for (field, allowed) in [
        (
            "ack_policy",
            &[
                r#""none""#,
                r#""all""#,
                r#""explicit""#,
                r#""flow_control""#,
            ][..],
        ),
        ("replay_policy", &[r#""instant""#, r#""original""#][..]),
        (
            "deliver_policy",
            &[
                r#""all""#,
                r#""last""#,
                r#""new""#,
                r#""by_start_sequence""#,
                r#""by_start_time""#,
                r#""last_per_subject""#,
                r#""undefined""#,
            ][..],
        ),
    ] {
        if let Some(value) = config.get(field) {
            let raw = raw_config
                .as_ref()
                .and_then(|ordered| js_ordered_raw_value(&ordered.0, field))
                .map(str::to_owned)
                .unwrap_or_else(|| serde_json::to_string(value).unwrap_or_default());
            if !allowed.contains(&raw.as_str()) {
                let go_quoted = format!("{raw:?}");
                return Err(js_error(
                    kind,
                    400,
                    10025,
                    &format!("invalid JSON: can not unmarshal {go_quoted}"),
                ));
            }
        }
    }
    // Upstream DeliverPolicy.UnmarshalJSON maps "undefined" to DeliverAll.
    if config.get("deliver_policy").and_then(Value::as_str) == Some("undefined") {
        config.insert("deliver_policy".into(), Value::String("all".into()));
    }
    // Upstream PriorityPolicy.UnmarshalJSON rejects unknown values with
    // "unknown priority policy: <raw JSON>" during request decoding.
    if let Some(value) = config.get("priority_policy") {
        let raw = raw_config
            .as_ref()
            .and_then(|ordered| js_ordered_raw_value(&ordered.0, "priority_policy"))
            .map(str::to_owned)
            .unwrap_or_else(|| serde_json::to_string(value).unwrap_or_default());
        let valid = matches!(
            raw.as_str(),
            r#""none""# | r#""overflow""# | r#""pinned_client""# | r#""prioritized""#
        );
        if !valid {
            return Err(js_error(
                kind,
                400,
                10025,
                &format!("invalid JSON: unknown priority policy: {raw}"),
            ));
        }
    }
    let pedantic = request
        .get("pedantic")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    // Upstream consumer API checks when the new-style subject carries an
    // optional filter token: multiple FilterSubjects are not allowed with that
    // API, and the payload FilterSubject must equal the subject filter.
    if let Some(filtered_subject) = subject_filter {
        if config
            .get("filter_subjects")
            .and_then(Value::as_array)
            .is_some_and(|values| !values.is_empty())
        {
            return Err(js_error(
                kind,
                400,
                10137,
                "consumer with multiple subject filters cannot use subject based API",
            ));
        }
        if config
            .get("filter_subject")
            .and_then(Value::as_str)
            .unwrap_or("")
            != filtered_subject
        {
            return Err(js_error(
                kind,
                400,
                10131,
                "Consumer create request did not match filtered subject from create subject",
            ));
        }
    }
    // Upstream checkConsumerCfg: consumer description is limited to JSMaxDescriptionLen.
    if config
        .get("description")
        .and_then(Value::as_str)
        .is_some_and(|description| description.len() > 4 * 1024)
    {
        return Err(js_error(
            kind,
            400,
            10107,
            "consumer description is too long, maximum allowed is 4096",
        ));
    }
    let has_multiple_filters = config
        .get("filter_subjects")
        .and_then(Value::as_array)
        .is_some_and(|values| !values.is_empty());
    if has_multiple_filters {
        if let Some(values) = config.get("filter_subjects").and_then(Value::as_array) {
            if values
                .iter()
                .any(|value| value.as_str().is_none_or(str::is_empty))
            {
                return Err(js_error(
                    kind,
                    400,
                    10139,
                    "consumer filter in FilterSubjects cannot be empty",
                ));
            }
        }
        if config
            .get("filter_subject")
            .and_then(Value::as_str)
            .is_some_and(|filter| !filter.is_empty())
        {
            return Err(js_error(
                kind,
                400,
                10136,
                "consumer cannot have both FilterSubject and FilterSubjects specified",
            ));
        }
    } else if let Some(filter) = config
        .get("filter_subject")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| subject_filter.map(str::to_owned))
    {
        config.insert("filter_subject".into(), Value::String(filter));
    }
    // Upstream checkConsumerCfg: every effective subject filter must be a
    // valid subject, and no filter may be a subset of another filter. The
    // effective list combines FilterSubject and FilterSubjects; the API
    // handler already rejects specifying both (10136).
    let effective_filters: Vec<String> = config
        .get("filter_subjects")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .filter(|filters| !filters.is_empty())
        .unwrap_or_else(|| {
            config
                .get("filter_subject")
                .and_then(Value::as_str)
                .map(|filter| vec![filter.to_owned()])
                .unwrap_or_default()
        });
    for (outer, subject) in effective_filters.iter().enumerate() {
        if !is_valid_subject(subject) {
            return Err(js_error(kind, 500, 10052, "invalid subject"));
        }
        for (inner, other) in effective_filters.iter().enumerate() {
            if inner != outer && filter_covers(other, subject) {
                return Err(js_error(
                    kind,
                    400,
                    10138,
                    "consumer subject filters cannot overlap",
                ));
            }
        }
    }
    // Upstream checkConsumerCfg: negative replica counts are rejected before
    // defaults are applied. Asset name validation runs on the effective
    // consumer name once it is derived below.
    if config
        .get("num_replicas")
        .and_then(Value::as_i64)
        .is_some_and(|replicas| replicas < 0)
    {
        return Err(js_error(
            kind,
            400,
            10133,
            "replicas count cannot be negative",
        ));
    }
    // Upstream consumer API name semantics: new-style and durable routes take
    // the consumer name from the subject token and ignore payload name; a
    // payload durable name must match the subject (10017), a durable route
    // requires one (10018), and the legacy ephemeral route rejects any durable
    // name in the request (10020).
    let payload_durable_name = config
        .get("durable_name")
        .and_then(Value::as_str)
        .unwrap_or("");
    let payload_durable_too_long =
        !payload_durable_name.is_empty() && payload_durable_name.len() > 255;
    if let Some(subject_consumer_name) = limits.api_consumer_name.as_deref() {
        if limits.api_durable_route {
            if payload_durable_name.is_empty() {
                return Err(js_error(
                    kind,
                    400,
                    10018,
                    "consumer expected to be durable but a durable name was not set",
                ));
            }
            if payload_durable_name != subject_consumer_name {
                return Err(js_error(
                    kind,
                    400,
                    10017,
                    "consumer name in subject does not match durable name in request",
                ));
            }
        } else if !payload_durable_name.is_empty() && payload_durable_name != subject_consumer_name
        {
            return Err(js_error(
                kind,
                400,
                10017,
                "consumer name in subject does not match durable name in request",
            ));
        }
    } else if limits.api_legacy_ephemeral && !payload_durable_name.is_empty() {
        return Err(js_error(
            kind,
            400,
            10020,
            "consumer expected to be ephemeral but a durable name was set in request",
        ));
    }
    let consumer_name = if let Some(subject_consumer_name) = limits.api_consumer_name.as_deref() {
        subject_consumer_name.to_owned()
    } else {
        config
            .get("name")
            .and_then(Value::as_str)
            .or_else(|| config.get("durable_name").and_then(Value::as_str))
            .unwrap_or(subject_name)
            .to_owned()
    };
    // Upstream checkConsumerCfg validates the effective consumer name first,
    // then the durable name, both with 500/10052 and distinct descriptions.
    if !js_is_valid_asset_name(&consumer_name) {
        return Err(js_error(
            kind,
            500,
            10052,
            "consumer name can not contain '.', '*', '>', '\\', '/'",
        ));
    }
    if !payload_durable_name.is_empty() && !js_is_valid_asset_name(payload_durable_name) {
        return Err(js_error(
            kind,
            500,
            10052,
            "consumer durable name can not contain '.', '*', '>', '\\', '/'",
        ));
    }
    // Upstream checkConsumerCfg: a direct consumer must be push based and
    // ephemeral. This guard runs after the API-level name checks above.
    if config
        .get("direct")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        let has_deliver_subject = config
            .get("deliver_subject")
            .and_then(Value::as_str)
            .is_some_and(|subject| !subject.is_empty());
        if !has_deliver_subject {
            return Err(js_error(
                kind,
                400,
                10090,
                "consumer direct requires a push based consumer",
            ));
        }
        if !payload_durable_name.is_empty() {
            return Err(js_error(
                kind,
                400,
                10091,
                "consumer direct requires an ephemeral consumer",
            ));
        }
    }
    // Upstream checkConsumerCfg: a provided durable name and consumer name
    // must be equal. On the API routes the S140 checks above already enforce
    // this (10017/10018/10020); this defensive check covers direct configs.
    if !payload_durable_name.is_empty() && payload_durable_name != consumer_name {
        return Err(js_error(
            kind,
            400,
            10132,
            "Consumer Durable and Name have to be equal if both are provided",
        ));
    }
    let legacy_autoname = limits.api_legacy_ephemeral
        && limits.api_consumer_name.is_none()
        && config
            .get("name")
            .and_then(Value::as_str)
            .is_none_or(|name| name.is_empty());
    if legacy_autoname {
        config.remove("name");
    } else {
        config.insert("name".into(), Value::String(consumer_name.clone()));
    }
    let defaults = [
        ("deliver_policy", serde_json::json!("all")),
        ("ack_policy", serde_json::json!("none")),
        ("replay_policy", serde_json::json!("instant")),
        ("max_deliver", serde_json::json!(-1)),
        ("num_replicas", serde_json::json!(0)),
    ];
    for (key, value) in defaults {
        config.entry(key.to_owned()).or_insert(value);
    }
    let ack_policy = config
        .get("ack_policy")
        .and_then(Value::as_str)
        .unwrap_or("none")
        .to_owned();
    let is_durable = config
        .get("durable_name")
        .and_then(Value::as_str)
        .is_some_and(|name| !name.is_empty());
    // Upstream setConsumerConfigDefaults: out-of-range numeric fields are
    // rejected in pedantic mode with 10157 and otherwise normalized so the
    // stored config matches Go's omitempty projection.
    let pedantic_error =
        |message: &str| js_error(kind, 400, 10157, &format!("pedantic mode: {message}"));
    if config
        .get("max_deliver")
        .and_then(Value::as_i64)
        .is_some_and(|value| value < -1)
    {
        if pedantic {
            return Err(pedantic_error("max_deliver must be set to -1"));
        }
        config.insert("max_deliver".into(), serde_json::json!(-1));
    }
    if config
        .get("max_waiting")
        .and_then(Value::as_i64)
        .is_some_and(|value| value < 0)
    {
        if pedantic {
            return Err(pedantic_error("max_waiting must not be negative"));
        }
        config.insert("max_waiting".into(), serde_json::json!(0));
    }
    if config
        .get("max_ack_pending")
        .and_then(Value::as_i64)
        .is_some_and(|value| value < -1)
    {
        if pedantic {
            return Err(pedantic_error("max_ack_pending must be set to -1"));
        }
        config.insert("max_ack_pending".into(), serde_json::json!(-1));
    }
    for (field, message) in [
        ("max_batch", "max_batch must not be negative"),
        ("max_expires", "max_expires must not be negative"),
        ("max_bytes", "max_bytes must not be negative"),
        ("idle_heartbeat", "idle_heartbeat must not be negative"),
        (
            "inactive_threshold",
            "inactive_threshold must not be negative",
        ),
        ("priority_timeout", "priority_timeout must not be negative"),
    ] {
        if config
            .get(field)
            .and_then(Value::as_i64)
            .is_some_and(|value| value < 0)
        {
            if pedantic {
                return Err(pedantic_error(message));
            }
            config.remove(field);
        }
    }
    // Upstream normalizes an explicit zero max_deliver to unlimited (-1),
    // matching the typed client's zero-value config semantics.
    if config
        .get("max_deliver")
        .and_then(Value::as_i64)
        .is_some_and(|value| value == 0 || value < -1)
    {
        config.insert("max_deliver".into(), serde_json::json!(-1));
    }
    let ack_none = config.get("ack_policy").and_then(Value::as_str) == Some("none");
    let has_deliver_subject = config
        .get("deliver_subject")
        .and_then(Value::as_str)
        .is_some_and(|subject| !subject.is_empty());
    if has_deliver_subject {
        // Push consumers may not set a non-zero max_waiting (checked as 10080
        // closer to checkConsumerCfg); only the zero value is omitted so the
        // CONSUMER.INFO projection matches Go omitempty.
        if config.get("max_waiting").and_then(Value::as_i64) == Some(0) {
            config.remove("max_waiting");
        }
    } else {
        if config
            .get("max_waiting")
            .and_then(Value::as_i64)
            .is_some_and(|value| value < 0)
        {
            config.insert("max_waiting".into(), serde_json::json!(0));
        }
        if config
            .get("max_waiting")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            == 0
        {
            config.insert("max_waiting".into(), serde_json::json!(512));
        }
    }
    let ack_wait_zero = config
        .get("ack_wait")
        .and_then(Value::as_i64)
        .is_none_or(|value| value == 0);
    if ack_wait_zero && matches!(ack_policy.as_str(), "explicit" | "all") {
        config.insert("ack_wait".into(), serde_json::json!(30_000_000_000u64));
    } else if ack_wait_zero {
        config.remove("ack_wait");
    }
    // Upstream setConsumerConfigDefaults: in pedantic mode the (possibly
    // defaulted) AckWait must equal the first BackOff entry before a
    // non-empty BackOff overrides AckWait.
    if pedantic {
        if let Some(first_backoff) = config
            .get("backoff")
            .and_then(Value::as_array)
            .and_then(|values| values.first())
            .and_then(Value::as_i64)
        {
            let ack_wait = config.get("ack_wait").and_then(Value::as_i64).unwrap_or(0);
            if ack_wait != first_backoff {
                return Err(js_error(
                    kind,
                    400,
                    10157,
                    "pedantic mode: first backoff value has to equal batch AckWait",
                ));
            }
        }
    }
    // Upstream setConsumerConfigDefaults: a non-empty BackOff overrides
    // AckWait (non-pedantic) with the first backoff entry.
    if let Some(first_backoff) = config
        .get("backoff")
        .and_then(Value::as_array)
        .and_then(|values| values.first())
        .and_then(Value::as_u64)
    {
        if first_backoff == 0 {
            config.remove("ack_wait");
        } else {
            config.insert("ack_wait".into(), serde_json::json!(first_backoff));
        }
    }
    // Upstream setConsumerConfigDefaults: stream consumer limits are applied
    // after AckWait/BackOff defaulting and before the ephemeral five-second
    // default. The server max_ack_pending limit caps the implicit 1000 default
    // and the server max_request_batch limit supplies the pull max_batch
    // default; pedantic mode requires the limit-dependent fields to be set
    // explicitly.
    if config
        .get("max_ack_pending")
        .and_then(Value::as_i64)
        .unwrap_or(0)
        == 0
    {
        if pedantic && limits.stream_max_ack_pending > 0 {
            return Err(pedantic_error(
                "max_ack_pending must be set if it's configured in stream limits",
            ));
        }
        if limits.stream_max_ack_pending > 0 {
            config.insert(
                "max_ack_pending".into(),
                serde_json::json!(limits.stream_max_ack_pending),
            );
        }
    }
    if config
        .get("inactive_threshold")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        == 0
    {
        if pedantic && limits.stream_inactive_threshold > 0 {
            return Err(pedantic_error(
                "inactive_threshold must be set if it's configured in stream limits",
            ));
        }
        if limits.stream_inactive_threshold > 0 {
            config.insert(
                "inactive_threshold".into(),
                serde_json::json!(limits.stream_inactive_threshold),
            );
        }
    }
    if !is_durable
        && config
            .get("inactive_threshold")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            == 0
    {
        // Upstream normalizeConsumerConfig defaults ephemeral consumers to
        // five seconds after stream limits are applied.
        config.insert(
            "inactive_threshold".into(),
            serde_json::json!(5_000_000_000u64),
        );
    }
    if !ack_none
        && config
            .get("max_ack_pending")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            == 0
    {
        let mut ack_pending = 1000i64;
        if limits.server_max_ack_pending > 0 && limits.server_max_ack_pending < ack_pending {
            ack_pending = limits.server_max_ack_pending;
        }
        config.insert("max_ack_pending".into(), serde_json::json!(ack_pending));
    }
    if ack_none
        && config
            .get("max_ack_pending")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            == 0
    {
        // Go omitempty omits the zero max_ack_pending for ack none.
        config.remove("max_ack_pending");
    }
    let is_push_for_limits = config
        .get("deliver_subject")
        .and_then(Value::as_str)
        .is_some_and(|subject| !subject.is_empty());
    if !is_push_for_limits
        && config.get("max_batch").and_then(Value::as_i64).unwrap_or(0) == 0
        && limits.server_max_request_batch > 0
    {
        if pedantic {
            return Err(pedantic_error(
                "max_request_batch must be set if it's JetStream limits are set",
            ));
        }
        config.insert(
            "max_batch".into(),
            serde_json::json!(limits.server_max_request_batch),
        );
    }
    for key in [
        "opt_start_seq",
        "idle_heartbeat",
        "inactive_threshold",
        "flow_control",
        "headers_only",
        "mem_storage",
        "direct",
        "sourcing",
        "sample_freq",
        "rate_limit_bps",
        "priority_timeout",
        "max_batch",
        "max_expires",
        "max_bytes",
    ] {
        if config.get(key).is_some_and(|value| {
            value.is_null() || value.as_u64() == Some(0) || value == &Value::Bool(false)
        }) {
            config.remove(key);
        }
    }
    // Upstream checkConsumerCfg uses gatherSubjectFilters(FilterSubject,
    // FilterSubjects), which appends the literal filter after the array. The
    // fields are mutually exclusive when both are non-empty, but an empty
    // FilterSubjects array must not hide a literal FilterSubject.
    //
    // ConsumerConfig marks BackOff, FilterSubjects and PriorityGroups with
    // omitempty, so Go never serializes a nil/empty slice. Normalize null and
    // empty arrays away after validation to keep CONSUMER.INFO projections
    // identical.
    for key in ["filter_subjects", "backoff", "priority_groups"] {
        if config
            .get(key)
            .is_some_and(|value| value.is_null() || value.as_array().is_some_and(Vec::is_empty))
        {
            config.remove(key);
        }
    }
    // The remaining optional ConsumerConfig strings use omitempty as well.
    // A null time pointer and the zero priority policy are also omitted by Go
    // rather than serialized as null or "none".
    for key in [
        "durable_name",
        "name",
        "description",
        "filter_subject",
        "deliver_subject",
        "deliver_group",
        "sample_freq",
    ] {
        if config
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(str::is_empty)
        {
            config.remove(key);
        }
    }
    for key in ["opt_start_time", "pause_until"] {
        if config.get(key).is_some_and(Value::is_null) {
            config.remove(key);
        }
    }
    // Upstream normalizeConsumerConfig stores PauseUntil in UTC whenever the
    // parsed location is not UTC. The consumer create response, INFO and LIST
    // all project that normalized timestamp.
    let pause_until = config
        .get("pause_until")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if let Some(pause_until) = pause_until
        && let Ok(deadline) = time::OffsetDateTime::parse(
            &pause_until,
            &time::format_description::well_known::Rfc3339,
        )
        && let Some(utc) = js_time_utc_string(deadline)
    {
        config.insert("pause_until".into(), Value::String(utc));
    }
    // Go decodes OptStartTime into time.Time and marshals it again with
    // RFC3339Nano semantics: trailing fractional zeroes are removed and a zero
    // offset is rendered as Z, while a non-zero offset is preserved.
    let opt_start_time = config
        .get("opt_start_time")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if let Some(opt_start_time) = opt_start_time
        && let Ok(deadline) = time::OffsetDateTime::parse(
            &opt_start_time,
            &time::format_description::well_known::Rfc3339,
        )
        && let Ok(canonical) = deadline.format(&time::format_description::well_known::Rfc3339)
    {
        config.insert("opt_start_time".into(), Value::String(canonical));
    }
    if config.get("priority_policy").and_then(Value::as_str) == Some("none") {
        config.remove("priority_policy");
    }
    // Upstream setConsumerConfigDefaults: flow-control ack policy implies
    // flow_control=true and an idle heartbeat of sourceHealthHB (1s) unless
    // the request explicitly asks for pedantic behavior.
    if ack_policy == "flow_control" && !pedantic {
        config.insert("flow_control".into(), Value::Bool(true));
        if config
            .get("idle_heartbeat")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            == 0
        {
            config.insert("idle_heartbeat".into(), serde_json::json!(1_000_000_000u64));
        }
    }
    // Upstream checkConsumerCfg: SampleFrequency is an optional string. The
    // suffix "%" is removed once before strconv.Atoi; a parse error or a
    // negative value returns 10095. Go formats Atoi failures as
    // `strconv.Atoi: parsing "<input>": invalid syntax|value out of range`;
    // a negative value passes Atoi and is reported with a nil error ("<nil>").
    if let Some(sample_frequency) = config.get("sample_freq").and_then(Value::as_str) {
        if !sample_frequency.is_empty() {
            let value = sample_frequency
                .strip_suffix('%')
                .unwrap_or(sample_frequency);
            match value.parse::<i64>() {
                Ok(sample) => {
                    if sample < 0 {
                        return Err(js_error(
                            kind,
                            400,
                            10095,
                            "failed to parse consumer sampling configuration: <nil>",
                        ));
                    }
                }
                Err(error) => {
                    let reason = match error.kind() {
                        std::num::IntErrorKind::PosOverflow
                        | std::num::IntErrorKind::NegOverflow => "value out of range",
                        _ => "invalid syntax",
                    };
                    return Err(js_error(
                        kind,
                        400,
                        10095,
                        &format!(
                            "failed to parse consumer sampling configuration: strconv.Atoi: parsing \"{value}\": {reason}"
                        ),
                    ));
                }
            }
        }
    }
    let required_level = js_consumer_required_api_level(&config);
    let metadata = config
        .entry("metadata".to_owned())
        .or_insert_with(|| serde_json::json!({}));
    if !metadata.is_object() {
        *metadata = serde_json::json!({});
    }
    if let Some(metadata) = metadata.as_object_mut() {
        metadata.insert("_nats.level".into(), Value::String("5".into()));
        metadata.insert(
            "_nats.req.level".into(),
            Value::String(required_level.to_string()),
        );
        metadata.insert(
            "_nats.ver".into(),
            Value::String(TARGET_NATS_VERSION.to_owned()),
        );
    }
    // Upstream checkConsumerCfg: the metadata map spends one byte per key
    // character plus one per value character, and the limit is 128KB. The
    // static metadata above is included; upstream only adds _nats.req.level
    // before this check, so the exact boundary is intentionally not claimed.
    let metadata_len: usize = config
        .get("metadata")
        .and_then(Value::as_object)
        .map(|metadata| {
            metadata
                .iter()
                .map(|(key, value)| key.len() + value.as_str().map(str::len).unwrap_or(0))
                .sum()
        })
        .unwrap_or(0);
    if metadata_len > 128 * 1024 {
        return Err(js_error(
            kind,
            400,
            10135,
            "consumer metadata exceeds maximum size of 128KB",
        ));
    }
    let priority_policy = config
        .get("priority_policy")
        .and_then(Value::as_str)
        .unwrap_or("none");
    let priority_groups = config
        .get("priority_groups")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if priority_policy != "none" {
        if has_deliver_subject {
            return Err(js_error(
                kind,
                400,
                10178,
                "priority groups can not be used with push consumers",
            ));
        }
        if priority_groups.is_empty() {
            return Err(js_error(
                kind,
                400,
                10159,
                "Setting PriorityPolicy requires at least one PriorityGroup to be set",
            ));
        }
        for group in &priority_groups {
            let name = group.as_str().unwrap_or("");
            if name.is_empty() {
                return Err(js_error(
                    kind,
                    400,
                    10161,
                    "Group name cannot be an empty string",
                ));
            }
            if !js_valid_priority_group_name(name) {
                return Err(js_error(
                    kind,
                    400,
                    10162,
                    "Valid priority group name must match A-Z, a-z, 0-9, -_/=)+ and may not exceed 16 characters",
                ));
            }
        }
    } else {
        if !priority_groups.is_empty() {
            return Err(js_error(
                kind,
                400,
                10196,
                "consumer can not have priority groups when policy is none",
            ));
        }
        let pinned_ttl = config
            .get("priority_timeout")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        if pinned_ttl > 0 {
            return Err(js_error(
                kind,
                400,
                10197,
                "PinnedTTL cannot be set when PriorityPolicy is none",
            ));
        }
    }
    if priority_policy == "pinned_client"
        && config
            .get("priority_timeout")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            <= 0
    {
        // normalizeConsumerConfig maps negative PinnedTTL to zero, then the
        // pinned policy receives JsDefaultPinnedTTL (two minutes).
        config.insert(
            "priority_timeout".into(),
            serde_json::json!(120_000_000_000u64),
        );
    }
    let is_push = config
        .get("deliver_subject")
        .and_then(Value::as_str)
        .is_some_and(|subject| !subject.is_empty());
    let heartbeat = config
        .get("idle_heartbeat")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let flow_control = config.get("flow_control").and_then(Value::as_bool) == Some(true);
    if config
        .get("backoff")
        .and_then(Value::as_array)
        .is_some_and(|values| {
            values
                .iter()
                .any(|value| value.as_i64().is_some_and(|delay| delay < 0))
        })
    {
        return Err(js_error(
            kind,
            400,
            10184,
            "consumer backoff needs to be positive",
        ));
    }
    if config
        .get("ack_wait")
        .and_then(Value::as_i64)
        .is_some_and(|value| value < 0)
    {
        return Err(js_error(
            kind,
            400,
            10183,
            "consumer ack wait needs to be positive",
        ));
    }
    if ack_policy == "flow_control" {
        if !is_push {
            return Err(js_error(
                kind,
                400,
                10218,
                "flow control ack policy requires a push based consumer",
            ));
        }
        if !flow_control {
            return Err(js_error(
                kind,
                400,
                10219,
                "flow control ack policy requires flow control",
            ));
        }
        if !(1_000_000_000..=60_000_000_000).contains(&heartbeat) {
            return Err(js_error(
                kind,
                500,
                10052,
                "flow control ack policy heartbeat needs to be between 1s and 1m0s",
            ));
        }
        if config
            .get("max_ack_pending")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            <= 0
        {
            return Err(js_error(
                kind,
                400,
                10220,
                "flow control ack policy requires max ack pending",
            ));
        }
        let has_backoff = config
            .get("backoff")
            .and_then(Value::as_array)
            .is_some_and(|values| !values.is_empty());
        if config.get("ack_wait").and_then(Value::as_u64).unwrap_or(0) != 0 || has_backoff {
            return Err(js_error(
                kind,
                400,
                10221,
                "flow control ack policy requires unset ack wait",
            ));
        }
        if config
            .get("max_deliver")
            .and_then(Value::as_i64)
            .unwrap_or(-1)
            > 0
        {
            return Err(js_error(
                kind,
                400,
                10222,
                "flow control ack policy requires unset max deliver",
            ));
        }
    }
    if let Some(backoff) = config.get("backoff").and_then(Value::as_array)
        && !backoff.is_empty()
    {
        let max_deliver = config
            .get("max_deliver")
            .and_then(Value::as_i64)
            .unwrap_or(-1);
        if max_deliver != -1 && backoff.len() as i64 > max_deliver {
            return Err(js_error(
                kind,
                400,
                10116,
                "max deliver is required to be > length of backoff values",
            ));
        }
    }
    if !is_push {
        if heartbeat > 0 {
            return Err(js_error(
                kind,
                400,
                10088,
                "consumer idle heartbeat requires a push based consumer",
            ));
        }
        if flow_control {
            return Err(js_error(
                kind,
                400,
                10089,
                "consumer flow control requires a push based consumer",
            ));
        }
        let max_batch_value = config.get("max_batch").and_then(Value::as_i64).unwrap_or(0);
        let max_expires_value = config
            .get("max_expires")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        if max_expires_value != 0 && max_expires_value < 1_000_000 {
            return Err(js_error(
                kind,
                400,
                10115,
                "consumer max request expires needs to be >= 1ms",
            ));
        }
        if limits.server_max_request_batch > 0 && max_batch_value > limits.server_max_request_batch
        {
            return Err(js_error(
                kind,
                400,
                10125,
                &format!(
                    "consumer max request batch exceeds server limit of {}",
                    limits.server_max_request_batch
                ),
            ));
        }
    } else {
        let deliver_subject = config
            .get("deliver_subject")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if contains_wildcard(deliver_subject) {
            return Err(js_error(
                kind,
                400,
                10079,
                "consumer deliver subject has wildcards",
            ));
        }
        if !is_valid_subject(deliver_subject) || js_reserved_deliver_subject(deliver_subject) {
            return Err(js_error(
                kind,
                400,
                10112,
                "invalid push consumer deliver subject",
            ));
        }
        if limits
            .stream_subjects
            .iter()
            .any(|stream_subject| subject_matches_filter(deliver_subject, stream_subject))
        {
            return Err(js_error(
                kind,
                400,
                10081,
                "consumer deliver subject forms a cycle",
            ));
        }
        if config
            .get("max_waiting")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            != 0
        {
            return Err(js_error(
                kind,
                400,
                10080,
                "consumer in push mode can not set max waiting",
            ));
        }
        if heartbeat > 0 && heartbeat < 100_000_000 {
            return Err(js_error(
                kind,
                400,
                10083,
                "consumer idle heartbeat needs to be >= 100ms",
            ));
        }
        if flow_control && heartbeat == 0 {
            return Err(js_error(
                kind,
                400,
                10108,
                "consumer with flow control also needs heartbeats",
            ));
        }
    }
    let max_ack_pending_value = config
        .get("max_ack_pending")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    if limits.server_max_ack_pending > 0 && max_ack_pending_value > limits.server_max_ack_pending {
        return Err(js_error(
            kind,
            400,
            10121,
            &format!(
                "consumer max ack pending exceeds system limit of {}",
                limits.server_max_ack_pending
            ),
        ));
    }
    if limits.stream_max_ack_pending > 0 && max_ack_pending_value > limits.stream_max_ack_pending {
        return Err(js_error(
            kind,
            400,
            10121,
            &format!(
                "consumer max ack pending exceeds system limit of {}",
                limits.stream_max_ack_pending
            ),
        ));
    }
    let inactive_threshold_value = config
        .get("inactive_threshold")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if limits.stream_inactive_threshold > 0
        && inactive_threshold_value > limits.stream_inactive_threshold
    {
        return Err(js_error(
            kind,
            400,
            10153,
            &format!(
                "consumer inactive threshold exceeds system limit of {}",
                js_go_duration_string(limits.stream_inactive_threshold)
            ),
        ));
    }
    // Upstream addConsumerWithAction: durable names are additionally limited
    // to JSMaxNameLen after checkConsumerCfg has completed.
    if payload_durable_too_long {
        return Err(js_error(
            kind,
            400,
            10102,
            "consumer name is too long, maximum allowed is 255",
        ));
    }
    Ok((Value::Object(config), consumer_name))
}

struct JsStartingSelection {
    next_seq: u64,
    delivered_stream_seq: u64,
    ack_floor_stream_seq: u64,
    skip_list: Vec<u64>,
    skip_resume: u64,
}

fn js_consumer_required_api_level(config: &serde_json::Map<String, Value>) -> u8 {
    let mut required = 0u8;
    let zero = time::Date::from_calendar_date(1, time::Month::January, 1)
        .expect("year 1 is a valid calendar date")
        .midnight()
        .assume_utc();
    let has_pause = config
        .get("pause_until")
        .and_then(Value::as_str)
        .and_then(|value| {
            time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).ok()
        })
        .is_some_and(|deadline| deadline != zero);
    if has_pause {
        required = required.max(1);
    }
    let priority_policy = config
        .get("priority_policy")
        .and_then(Value::as_str)
        .unwrap_or("none");
    let has_priority_timeout = config
        .get("priority_timeout")
        .and_then(Value::as_i64)
        .unwrap_or(0)
        != 0;
    let has_priority_groups = config
        .get("priority_groups")
        .and_then(Value::as_array)
        .is_some_and(|groups| !groups.is_empty());
    if priority_policy != "none" || has_priority_timeout || has_priority_groups {
        required = required.max(1);
    }
    if config.get("ack_policy").and_then(Value::as_str) == Some("flow_control") {
        required = required.max(4);
    }
    required
}

fn js_set_consumer_static_metadata(config: &mut serde_json::Map<String, Value>) {
    let required = js_consumer_required_api_level(config);
    let metadata = config
        .entry("metadata".to_owned())
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    if !metadata.is_object() {
        *metadata = Value::Object(serde_json::Map::new());
    }
    if let Some(metadata) = metadata.as_object_mut() {
        metadata.insert(
            "_nats.req.level".to_owned(),
            Value::String(required.to_string()),
        );
    }
}

fn js_consumer_filter_subjects(config: &Value) -> Vec<String> {
    let mut filters: Vec<String> = config
        .get("filter_subjects")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    if let Some(filter) = config.get("filter_subject").and_then(Value::as_str)
        && !filter.is_empty()
    {
        filters.push(filter.to_owned());
    }
    filters
}

fn js_subject_matches_filters(subject: &str, filters: &[String]) -> bool {
    filters.is_empty()
        || filters
            .iter()
            .any(|pattern| subject_matches_filter(subject, pattern))
}

fn js_select_starting_sequence(
    stream: &JsStream,
    config: &Value,
    filter_subjects: &[String],
) -> Result<JsStartingSelection, Vec<u8>> {
    let policy = config
        .get("deliver_policy")
        .and_then(Value::as_str)
        .unwrap_or("all");
    let opt_start_seq = config
        .get("opt_start_seq")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let opt_start_time = config.get("opt_start_time").and_then(Value::as_str);
    let invalid_policy =
        |description: String| js_error("consumer_create_response", 400, 10094, &description);
    let no_extra_start = |name: &str| -> Result<(), Vec<u8>> {
        if opt_start_seq > 0 {
            return Err(invalid_policy(format!(
                "consumer delivery policy is deliver {name}, but optional start sequence is also set"
            )));
        }
        if opt_start_time.is_some() {
            return Err(invalid_policy(format!(
                "consumer delivery policy is deliver {name}, but optional start time is also set"
            )));
        }
        Ok(())
    };

    let mut skip_list = Vec::new();
    let mut skip_resume = 0;
    let next_seq = match policy {
        "all" => {
            no_extra_start("all")?;
            if stream.first_seq == 0 {
                1
            } else {
                stream.first_seq
            }
        }
        "last" => {
            no_extra_start("last")?;
            stream
                .messages
                .values()
                .filter(|message| js_subject_matches_filters(&message.subject, filter_subjects))
                .map(|message| message.seq)
                .max()
                .unwrap_or(stream.first_seq.max(1))
        }
        "new" => {
            no_extra_start("new")?;
            stream.last_seq.saturating_add(1)
        }
        "by_start_sequence" => {
            if opt_start_seq == 0 {
                return Err(invalid_policy(
                    "consumer delivery policy is deliver by start sequence, but optional start sequence is not set"
                        .to_owned(),
                ));
            }
            if opt_start_time.is_some() {
                return Err(invalid_policy(
                    "consumer delivery policy is deliver by start sequence, but optional start time is also set"
                        .to_owned(),
                ));
            }
            // Upstream selectStartingSeqNo clamps an explicit OptStartSeq only
            // against FirstSeq; a start beyond LastSeq is retained as-is.
            opt_start_seq.max(stream.first_seq)
        }
        "by_start_time" => {
            let Some(raw_start_time) = opt_start_time else {
                return Err(invalid_policy(
                    "consumer delivery policy is deliver by start time, but optional start time is not set"
                        .to_owned(),
                ));
            };
            if opt_start_seq != 0 {
                return Err(invalid_policy(
                    "consumer delivery policy is deliver by start time, but optional start start sequence is also set"
                        .to_owned(),
                ));
            }
            let Ok(start_time) = time::OffsetDateTime::parse(
                raw_start_time,
                &time::format_description::well_known::Rfc3339,
            ) else {
                return Err(js_error(
                    "consumer_create_response",
                    400,
                    10003,
                    "consumer opt_start_time must be a valid RFC3339 timestamp",
                ));
            };
            let mut next_seq = stream
                .messages
                .values()
                .find(|message| {
                    time::OffsetDateTime::parse(
                        &message.time,
                        &time::format_description::well_known::Rfc3339,
                    )
                    .is_ok_and(|message_time| message_time >= start_time)
                })
                .map(|message| message.seq)
                .unwrap_or_else(|| stream.last_seq.saturating_add(1));
            if !filter_subjects.is_empty() {
                let mut nseq = stream.last_seq;
                for filter in filter_subjects {
                    let first_match = stream
                        .messages
                        .values()
                        .find(|message| subject_matches_filter(&message.subject, filter))
                        .map(|message| message.seq);
                    if let Some(first) = first_match {
                        if first >= next_seq && first < nseq {
                            nseq = first;
                        }
                    }
                }
                if nseq > next_seq && nseq < stream.last_seq {
                    next_seq = nseq;
                }
            }
            next_seq
        }
        "last_per_subject" => {
            no_extra_start("last per subject")?;
            if filter_subjects.is_empty() {
                return Err(invalid_policy(
                    "consumer delivery policy is deliver last per subject, but optional filter subject is not set"
                        .to_owned(),
                ));
            }
            let max_msgs_per_subject = stream
                .config
                .get("max_msgs_per_subject")
                .and_then(Value::as_i64)
                .unwrap_or(-1);
            if max_msgs_per_subject == 1 {
                stream.first_seq.max(1)
            } else {
                skip_resume = stream.last_seq;
                let mut latest_per_subject: BTreeMap<&str, u64> = BTreeMap::new();
                for message in stream
                    .messages
                    .values()
                    .filter(|message| js_subject_matches_filters(&message.subject, filter_subjects))
                {
                    latest_per_subject.insert(message.subject.as_str(), message.seq);
                }
                let mut seqs: Vec<u64> = latest_per_subject.into_values().collect();
                seqs.sort_unstable();
                if let Some(first) = seqs.first().copied() {
                    skip_list = seqs;
                    first
                } else if stream.first_seq == 0 {
                    1
                } else {
                    stream.last_seq
                }
            }
        }
        _ => {
            return Err(invalid_policy(format!(
                "unknown consumer delivery policy {policy}"
            )));
        }
    };
    let initial_floor = next_seq.saturating_sub(1);
    Ok(JsStartingSelection {
        next_seq,
        delivered_stream_seq: initial_floor,
        ack_floor_stream_seq: initial_floor,
        skip_list,
        skip_resume,
    })
}

fn js_consumer_num_pending(stream: &JsStream, consumer: &JsConsumer) -> usize {
    let filters = &consumer.filter_subjects;
    let is_last_per_subject = consumer
        .config
        .get("deliver_policy")
        .and_then(Value::as_str)
        == Some("last_per_subject");
    if is_last_per_subject && !consumer.skip_list.is_empty() {
        consumer
            .skip_list
            .iter()
            .filter(|seq| stream.messages.contains_key(seq))
            .count()
            + stream
                .messages
                .values()
                .filter(|message| {
                    message.seq > consumer.skip_resume
                        && js_subject_matches_filters(&message.subject, filters)
                })
                .count()
    } else {
        stream
            .messages
            .values()
            .filter(|message| {
                message.seq >= consumer.next_seq
                    && js_subject_matches_filters(&message.subject, filters)
            })
            .count()
    }
}

fn js_consumer_json(
    stream: &JsStream,
    stream_name: &str,
    consumer: &JsConsumer,
    kind: &str,
) -> Value {
    let num_pending = js_consumer_num_pending(stream, consumer);
    let mut info = serde_json::json!({
        "type": format!("io.nats.jetstream.api.v1.{kind}"),
        "stream_name": stream_name,
        "name": consumer.name,
        "created": consumer.created,
        "config": consumer.config,
        "delivered": {
            "consumer_seq": consumer.delivered_consumer_seq,
            "stream_seq": consumer.delivered_stream_seq,
        },
        "ack_floor": {
            "consumer_seq": consumer.ack_floor_consumer_seq,
            "stream_seq": consumer.ack_floor_stream_seq,
        },
        "num_ack_pending": consumer
            .pending
            .values()
            .filter(|pending| !pending.exhausted)
            .count(),
        "num_redelivered": consumer
            .pending
            .values()
            .filter(|pending| pending.store_pending && pending.deliveries > 1)
            .count(),
        "num_waiting": consumer.waiting_count,
        "num_pending": num_pending,
        "ts": js_now(),
    });
    if let Some(last_active) = &consumer.last_active {
        info["delivered"]["last_active"] = Value::String(last_active.clone());
    }
    if let Some(last_active) = &consumer.ack_last_active {
        info["ack_floor"]["last_active"] = Value::String(last_active.clone());
    }
    if let Some(group) = consumer
        .config
        .get("priority_groups")
        .and_then(Value::as_array)
        .and_then(|groups| groups.first())
        .and_then(Value::as_str)
    {
        // Upstream projects the first configured priority group into
        // ConsumerInfo. No pin can be assigned here yet, so its client id is
        // omitted and its Go zero time is serialized explicitly.
        info["priority_groups"] = serde_json::json!([{
            "group": group,
            "pinned_ts": "0001-01-01T00:00:00Z",
        }]);
    }
    if consumer.push_bound {
        info["push_bound"] = Value::Bool(true);
    }
    if let Some(pause_until) = js_consumer_pause_deadline(consumer) {
        let now = time::OffsetDateTime::now_utc();
        if now < pause_until {
            info["paused"] = Value::Bool(true);
            info["pause_remaining"] = serde_json::json!((pause_until - now).whole_nanoseconds());
        }
    }
    info
}

fn js_consumer_list_item(stream: &JsStream, stream_name: &str, consumer: &JsConsumer) -> Value {
    let mut item = js_consumer_json(stream, stream_name, consumer, "consumer_list_response");
    if let Some(object) = item.as_object_mut() {
        object.remove("type");
    }
    if let Some(config) = item.get_mut("config").and_then(Value::as_object_mut) {
        let required_level = config
            .get("metadata")
            .and_then(Value::as_object)
            .and_then(|metadata| metadata.get("_nats.req.level"))
            .cloned()
            .unwrap_or_else(|| Value::String("0".to_owned()));
        config.insert(
            "metadata".into(),
            serde_json::json!({"_nats.req.level": required_level}),
        );
    }
    item
}

fn js_reserved_deliver_subject(subject: &str) -> bool {
    if subject.starts_with("_R_.") || subject.starts_with("_GR_.") || subject.starts_with("$GR.") {
        return true;
    }
    let mut tokens = subject.split('.');
    if tokens.next() != Some("$JS") {
        return false;
    }
    match tokens.next().unwrap_or_default() {
        "API" | "ACK" | "FC" | "SNAPSHOT" | "EVENT" => true,
        _ => tokens.next() == Some("API"),
    }
}

fn js_consumer_rate_burst(max_msg_size: i64, max_payload: usize) -> f64 {
    if max_msg_size > 0 {
        max_msg_size as f64
    } else if max_payload > 0 {
        max_payload as f64
    } else {
        1_048_576.0
    }
}

fn js_apply_consumer_update(
    consumer: &mut JsConsumer,
    new_config: &Value,
    current_rate_burst: f64,
) -> Result<(), Vec<u8>> {
    let old_deliver = consumer
        .config
        .get("deliver_subject")
        .and_then(Value::as_str);
    let new_deliver = new_config.get("deliver_subject").and_then(Value::as_str);
    let old_inactive = consumer
        .config
        .get("inactive_threshold")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let old_rate = consumer
        .config
        .get("rate_limit_bps")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if old_deliver.is_none() && new_deliver.is_some() {
        return Err(js_error(
            "consumer_create_response",
            400,
            10003,
            "can not update pull consumer to push based",
        ));
    }
    if old_deliver.is_some() && new_deliver.is_none() {
        return Err(js_error(
            "consumer_create_response",
            400,
            10003,
            "can not update push consumer to pull based",
        ));
    }
    if new_deliver.is_none()
        && new_config
            .get("rate_limit_bps")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            > 0
    {
        return Err(js_error(
            "consumer_create_response",
            400,
            10086,
            "consumer in pull mode can not have rate limit set",
        ));
    }
    for (field, message) in [
        ("deliver_policy", "deliver policy can not be updated"),
        ("ack_policy", "ack policy can not be updated"),
        ("replay_policy", "replay policy can not be updated"),
        ("max_waiting", "max waiting can not be updated"),
        ("opt_start_seq", "start sequence can not be updated"),
        ("opt_start_time", "start time can not be updated"),
        ("heartbeat", "heart beats can not be updated"),
        ("flow_control", "flow control can not be updated"),
    ] {
        if consumer.config.get(field) != new_config.get(field) {
            return Err(js_error("consumer_create_response", 400, 10003, message));
        }
    }
    for field in [
        "ack_wait",
        "max_deliver",
        "max_ack_pending",
        "headers_only",
        "description",
        "metadata",
        "deliver_subject",
        "rate_limit_bps",
        "sample_freq",
        "inactive_threshold",
    ] {
        if let Some(value) = new_config.get(field) {
            if let Some(config) = consumer.config.as_object_mut() {
                config.insert(field.to_owned(), value.clone());
            }
        }
    }
    if let Some(config) = consumer.config.as_object_mut() {
        if let Some(backoff) = new_config.get("backoff") {
            config.insert("backoff".to_owned(), backoff.clone());
        } else {
            config.remove("backoff");
        }
    }
    if let Some(config) = consumer.config.as_object_mut() {
        if new_config
            .get("headers_only")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            config.insert("headers_only".to_owned(), Value::Bool(true));
        } else {
            config.remove("headers_only");
        }
        if new_config
            .get("description")
            .and_then(Value::as_str)
            .is_some_and(|description| !description.is_empty())
        {
            if let Some(description) = new_config.get("description") {
                config.insert("description".to_owned(), description.clone());
            }
        } else {
            config.remove("description");
        }
        for field in ["max_batch", "max_bytes", "max_expires"] {
            let value = new_config
                .get(field)
                .cloned()
                .unwrap_or(serde_json::json!(0));
            let is_zero = value.as_i64() == Some(0) || value.as_u64() == Some(0);
            if is_zero {
                config.remove(field);
            } else {
                config.insert(field.to_owned(), value);
            }
        }
        for field in ["rate_limit_bps", "sample_freq", "inactive_threshold"] {
            if let Some(value) = new_config.get(field) {
                config.insert(field.to_owned(), value.clone());
            } else {
                config.remove(field);
            }
        }
    }
    let new_inactive = consumer
        .config
        .get("inactive_threshold")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if new_inactive != old_inactive {
        // Upstream restarts the inactive deadline when the threshold changes.
        consumer.inactive_since = tokio::time::Instant::now();
    }
    let new_rate = consumer
        .config
        .get("rate_limit_bps")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if new_rate != old_rate {
        let now = tokio::time::Instant::now();
        if new_rate != 0 {
            consumer.rate_burst = current_rate_burst;
        }
        if new_rate == 0 || old_rate == 0 {
            consumer.rate_tokens = None;
        } else if let Some(tokens) = consumer.rate_tokens.as_mut() {
            let elapsed = now.saturating_duration_since(consumer.rate_last_refill);
            *tokens += elapsed.as_secs_f64() * (consumer.rate_bps as f64 / 8.0);
        }
        consumer.rate_bps = new_rate;
        consumer.rate_last_refill = now;
    }
    let new_filters = js_consumer_filter_subjects(new_config);
    if new_filters != consumer.filter_subjects {
        // The runtime matcher and the serialized consumer config are two
        // separate representations. Updating only the former makes a
        // successful filter update invisible to typed ConsumerInfo and to a
        // later persisted snapshot. Keep the public config normalized like a
        // newly created consumer.
        if let Some(config) = consumer.config.as_object_mut() {
            config.remove("filter_subject");
            config.remove("filter_subjects");
            if new_filters.len() == 1 {
                config.insert(
                    "filter_subject".to_owned(),
                    Value::String(new_filters[0].clone()),
                );
            } else if !new_filters.is_empty() {
                config.insert("filter_subjects".to_owned(), serde_json::json!(new_filters));
            }
        }
        consumer.filter_subjects = new_filters;
    }
    if let Some(config) = consumer.config.as_object_mut() {
        js_set_consumer_static_metadata(config);
    }
    Ok(())
}

fn js_max_ack_pending_slots(limit: i64) -> usize {
    usize::try_from(limit).unwrap_or(usize::MAX)
}

/// Reads the effective max ack pending from a stored consumer config. Ack none
/// consumers omit the zero max_ack_pending from CONSUMER.INFO (Go omitempty),
/// so a missing field means unlimited (0), while other consumers fall back to
/// the implicit 1000 default for legacy stored configs.
fn js_consumer_max_ack_pending(config: &Value) -> i64 {
    config
        .get("max_ack_pending")
        .and_then(Value::as_i64)
        .unwrap_or_else(|| {
            if config.get("ack_policy").and_then(Value::as_str) == Some("none") {
                0
            } else {
                1000
            }
        })
}

fn js_go_duration_string(nanos: u64) -> String {
    // Mirrors Go's time.Duration.String for non-negative durations: the
    // largest exact unit below one second uses up to 3/6 fractional digits
    // for microseconds/milliseconds while nanoseconds print without a
    // fraction, and durations of at least one second use h/m/s with up to
    // 9 fractional second digits.
    const SECOND: u64 = 1_000_000_000;
    let fraction = |value: u64, precision: u32| -> String {
        let mut digits = String::new();
        let mut value = value;
        let mut print = false;
        for _ in 0..precision {
            let digit = value % 10;
            value /= 10;
            if digit != 0 {
                print = true;
            }
            if print {
                digits.push((b'0' + digit as u8) as char);
            }
        }
        if !print {
            return String::new();
        }
        digits.push('.');
        digits.chars().rev().collect()
    };
    if nanos == 0 {
        return "0s".to_owned();
    }
    if nanos < SECOND {
        let (precision, unit) = if nanos < 1_000 {
            (0u32, "ns")
        } else if nanos < 1_000_000 {
            (3u32, "µs")
        } else {
            (6u32, "ms")
        };
        let mut whole = nanos;
        for _ in 0..precision {
            whole /= 10;
        }
        let mut text = format!("{whole}{}", fraction(nanos, precision));
        text.push_str(unit);
        return text;
    }
    let seconds = nanos / SECOND;
    let mut text = String::new();
    if seconds < 60 {
        text.push_str(&seconds.to_string());
    } else {
        let secs = seconds % 60;
        let minutes = seconds / 60;
        if minutes < 60 {
            text.push_str(&format!("{minutes}m{secs}"));
        } else {
            let mins = minutes % 60;
            let hours = minutes / 60;
            text.push_str(&format!("{hours}h{mins}m{secs}"));
        }
    }
    text.push_str(&fraction(nanos, 9));
    text.push('s');
    text
}

/// Parses a Go `time.ParseDuration` string into signed nanoseconds.
///
/// This mirrors the integer/fraction accumulation and overflow checks of
/// Go's `time.ParseDuration`, including the deprecated `us` spelling and both
/// micro symbols, so NAK delay arguments follow upstream `processNak`.
fn js_parse_go_duration(input: &str) -> Option<i64> {
    const MAX_DURATION: u64 = 1 << 63;
    let mut s = input;
    let mut negative = false;
    if let Some(first) = s.as_bytes().first() {
        if *first == b'-' || *first == b'+' {
            negative = *first == b'-';
            s = &s[1..];
        }
    }
    if s == "0" {
        return Some(0);
    }
    if s.is_empty() {
        return None;
    }
    let mut duration = 0u64;
    while !s.is_empty() {
        if !(s.starts_with('.') || s.as_bytes()[0].is_ascii_digit()) {
            return None;
        }
        let (value, remainder) = js_go_leading_int(s)?;
        let has_integer = remainder.len() != s.len();
        s = remainder;
        let mut fraction = 0u64;
        let mut scale = 1f64;
        let mut has_fraction = false;
        if let Some(remainder) = s.strip_prefix('.') {
            let (parsed, parsed_scale, remainder) = js_go_leading_fraction(remainder);
            has_fraction = remainder.len() != s.len() - 1;
            fraction = parsed;
            scale = parsed_scale;
            s = remainder;
        }
        if !has_integer && !has_fraction {
            return None;
        }
        let mut unit_len = 0usize;
        while let Some(byte) = s.as_bytes().get(unit_len) {
            if *byte == b'.' || byte.is_ascii_digit() {
                break;
            }
            unit_len += 1;
        }
        if unit_len == 0 {
            return None;
        }
        let unit_name = &s[..unit_len];
        let unit = match unit_name {
            "ns" => 1u64,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return None,
        };
        s = &s[unit_len..];
        if value > MAX_DURATION / unit {
            return None;
        }
        let mut part = value * unit;
        if fraction > 0 {
            part = part.checked_add((fraction as f64 * (unit as f64 / scale)) as u64)?;
            if part > MAX_DURATION {
                return None;
            }
        }
        duration = duration.checked_add(part)?;
        if duration > MAX_DURATION {
            return None;
        }
    }
    if negative {
        if duration == MAX_DURATION {
            Some(i64::MIN)
        } else {
            Some(-(duration as i64))
        }
    } else if duration > i64::MAX as u64 {
        None
    } else {
        Some(duration as i64)
    }
}

/// Mirrors upstream `getMessageTTL`/`parseMessageTTL`:
/// - absent/empty: `Ok(0)`;
/// - case-insensitive `never`: `Ok(-1)`;
/// - Go duration >= 1s: positive whole seconds (fractions truncated);
/// - otherwise a digits-only decimal integer of seconds (upstream
///   `parseInt64`, including wraparound) when non-negative;
/// - any other value or a duration below one second: `Err(())`.
fn js_message_ttl(headers: Option<&[u8]>) -> Result<i64, ()> {
    let Some(value) = js_header_value(headers, "Nats-TTL").filter(|value| !value.is_empty()) else {
        return Ok(0);
    };
    if value.eq_ignore_ascii_case("never") {
        return Ok(-1);
    }
    if let Some(duration) = js_parse_go_duration(value) {
        if duration < 1_000_000_000 {
            return Err(());
        }
        return Ok(duration / 1_000_000_000);
    }
    let ttl = js_parse_int64_decimal_wrapping(value.as_bytes());
    if ttl < 0 {
        return Err(());
    }
    Ok(ttl)
}

/// Upstream `parseInt64` accepts only ASCII digits and deliberately performs
/// wrapping `int64` arithmetic. Failure is reported as `-1`.
fn js_parse_int64_decimal_wrapping(bytes: &[u8]) -> i64 {
    if bytes.is_empty() {
        return -1;
    }
    let mut value = 0i64;
    for byte in bytes {
        if !byte.is_ascii_digit() {
            return -1;
        }
        value = value.wrapping_mul(10).wrapping_add(i64::from(*byte - b'0'));
    }
    value
}

fn js_go_leading_int(s: &str) -> Option<(u64, &str)> {
    const MAX_DURATION: u64 = 1 << 63;
    let mut value = 0u64;
    let mut index = 0usize;
    while let Some(byte) = s.as_bytes().get(index) {
        if !byte.is_ascii_digit() {
            break;
        }
        if value > MAX_DURATION / 10 {
            return None;
        }
        value = value * 10 + u64::from(byte - b'0');
        if value > MAX_DURATION {
            return None;
        }
        index += 1;
    }
    Some((value, &s[index..]))
}

fn js_go_leading_fraction(s: &str) -> (u64, f64, &str) {
    const MAX_DURATION: u64 = 1 << 63;
    let mut value = 0u64;
    let mut scale = 1f64;
    let mut overflow = false;
    let mut index = 0usize;
    while let Some(byte) = s.as_bytes().get(index) {
        if !byte.is_ascii_digit() {
            break;
        }
        index += 1;
        if overflow {
            continue;
        }
        if value > (i64::MAX as u64) / 10 {
            overflow = true;
            continue;
        }
        let next = value * 10 + u64::from(byte - b'0');
        if next > MAX_DURATION {
            overflow = true;
            continue;
        }
        value = next;
        scale *= 10.0;
    }
    (value, scale, &s[index..])
}

fn js_json_go_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn js_pull_json_number_error(number: &str, field: &str, go_type: &str) -> String {
    format!(
        "json: cannot unmarshal number {number} into Go struct field .{field} of type {go_type}"
    )
}

fn js_pull_json_int_value_error(value: &Value, field: &str, go_type: &str) -> Option<String> {
    if value.is_null() || value.as_i64().is_some() {
        return None;
    }
    let kind = if value.is_number() {
        format!("number {value}")
    } else {
        js_json_go_kind(value).to_owned()
    };
    Some(format!(
        "json: cannot unmarshal {kind} into Go struct field .{field} of type {go_type}"
    ))
}

fn js_pull_json_scalar_value_error(
    value: &Value,
    field: &str,
    go_type: &str,
    accepts: fn(&Value) -> bool,
) -> Option<String> {
    if value.is_null() || accepts(value) {
        return None;
    }
    Some(format!(
        "json: cannot unmarshal {} into Go struct field .{field} of type {go_type}",
        js_json_go_kind(value)
    ))
}

fn js_pull_json_int_field_error(request: &Value, field: &str, go_type: &str) -> Option<String> {
    js_pull_json_int_value_error(request.get(field)?, field, go_type)
}

fn js_pull_json_scalar_field_error(
    request: &Value,
    field: &str,
    go_type: &str,
    accepts: fn(&Value) -> bool,
) -> Option<String> {
    js_pull_json_scalar_value_error(request.get(field)?, field, go_type, accepts)
}

struct JsOrderedJsonObject(Vec<(String, Box<RawValue>)>);

impl<'de> Deserialize<'de> for JsOrderedJsonObject {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct OrderedFieldsVisitor;

        impl<'de> Visitor<'de> for OrderedFieldsVisitor {
            type Value = JsOrderedJsonObject;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a pull request JSON object")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut fields = Vec::new();
                while let Some(key) = map.next_key::<String>()? {
                    let value = map.next_value::<Box<RawValue>>()?;
                    fields.push((key, value));
                }
                Ok(JsOrderedJsonObject(fields))
            }
        }

        deserializer.deserialize_map(OrderedFieldsVisitor)
    }
}

fn js_pull_json_ordered_int_error(
    value: &Value,
    raw: &str,
    field: &str,
    go_type: &str,
) -> Option<String> {
    if value.is_null() || value.as_i64().is_some() {
        return None;
    }
    if value.is_number() {
        Some(js_pull_json_number_error(raw, field, go_type))
    } else {
        js_pull_json_int_value_error(value, field, go_type)
    }
}

fn js_pull_request_ordered_type_error(fields: &[(String, Box<RawValue>)]) -> Option<String> {
    fields.iter().find_map(|(field, raw)| {
        let raw_text = raw.get().trim();
        let value: Value = serde_json::from_str(raw_text).ok()?;
        match field.as_str() {
            "expires" => js_pull_json_ordered_int_error(&value, raw_text, field, "time.Duration"),
            "batch" => js_pull_json_ordered_int_error(&value, raw_text, field, "int"),
            "max_bytes" => js_pull_json_ordered_int_error(&value, raw_text, field, "int"),
            "no_wait" => js_pull_json_scalar_value_error(&value, field, "bool", Value::is_boolean),
            "idle_heartbeat" => {
                js_pull_json_ordered_int_error(&value, raw_text, field, "time.Duration")
            }
            "group" => js_pull_json_scalar_value_error(&value, field, "string", Value::is_string),
            "min_pending" => js_pull_json_ordered_int_error(&value, raw_text, field, "int64"),
            "min_ack_pending" => js_pull_json_ordered_int_error(&value, raw_text, field, "int64"),
            "id" => js_pull_json_scalar_value_error(&value, field, "string", Value::is_string),
            "priority" => js_pull_json_ordered_int_error(&value, raw_text, field, "int"),
            _ => None,
        }
    })
}

/// Returns the encoding/json type error Go reports when unmarshalling a pull
/// request into JSApiConsumerGetNextRequest, in Go struct field order. This is
/// the fallback when ordered input fields are unavailable.
fn js_pull_request_json_type_error(request: &Value) -> Option<String> {
    js_pull_json_int_field_error(request, "expires", "time.Duration")
        .or_else(|| js_pull_json_int_field_error(request, "batch", "int"))
        .or_else(|| js_pull_json_int_field_error(request, "max_bytes", "int"))
        .or_else(|| js_pull_json_scalar_field_error(request, "no_wait", "bool", Value::is_boolean))
        .or_else(|| js_pull_json_int_field_error(request, "idle_heartbeat", "time.Duration"))
        .or_else(|| js_pull_json_scalar_field_error(request, "group", "string", Value::is_string))
        .or_else(|| js_pull_json_int_field_error(request, "min_pending", "int64"))
        .or_else(|| js_pull_json_int_field_error(request, "min_ack_pending", "int64"))
        .or_else(|| js_pull_json_scalar_field_error(request, "id", "string", Value::is_string))
        .or_else(|| js_pull_json_int_field_error(request, "priority", "int"))
}

fn js_json_error_byte(payload: &[u8], error: &serde_json::Error) -> Option<u8> {
    let mut line = 1usize;
    let mut column = 1usize;
    for &byte in payload {
        if line == error.line() && column == error.column() {
            return Some(byte);
        }
        if byte == b'\n' {
            line += 1;
            column = 1;
        } else {
            column += 1;
        }
    }
    None
}

fn js_go_invalid_character(byte: u8) -> String {
    match byte {
        b'\'' => "'\\''".to_owned(),
        b'\\' => "'\\\\'".to_owned(),
        b'\n' => "'\\n'".to_owned(),
        b'\r' => "'\\r'".to_owned(),
        b'\t' => "'\\t'".to_owned(),
        0x20..=0x7e => format!("'{}'", byte as char),
        _ => format!("'\\x{byte:02x}'"),
    }
}

/// Maps serde_json syntax errors to the text Go encoding/json reports for the
/// same offending byte. Unknown syntax classes return None for the caller's
/// generic fallback.
fn js_go_json_syntax_error_detail(payload: &[u8], error: &serde_json::Error) -> Option<String> {
    if error.is_eof() {
        return Some("unexpected end of JSON input".to_owned());
    }
    let invalid = js_json_error_byte(payload, error)
        .map(js_go_invalid_character)
        .unwrap_or_else(|| "unknown".to_owned());
    let message = error.to_string();
    if message.starts_with("expected value") {
        Some(format!(
            "invalid character {invalid} looking for beginning of value"
        ))
    } else if message.starts_with("key must be a string")
        || (message.starts_with("trailing comma") && invalid == "'}'")
    {
        Some(format!(
            "invalid character {invalid} looking for beginning of object key string"
        ))
    } else if message.starts_with("expected `:`") {
        Some(format!("invalid character {invalid} after object key"))
    } else if message.starts_with("expected `,` or `}`") {
        Some(format!(
            "invalid character {invalid} after object key:value pair"
        ))
    } else if message.starts_with("trailing characters") {
        Some(format!("invalid character {invalid} after top-level value"))
    } else if message.starts_with("invalid number") && invalid == "'}'" {
        Some(format!("invalid character {invalid} in numeric literal"))
    } else {
        None
    }
}

fn js_json_error_offset(payload: &[u8], error: &serde_json::Error) -> Option<usize> {
    let mut line = 1usize;
    let mut column = 1usize;
    for (index, &byte) in payload.iter().enumerate() {
        if line == error.line() && column == error.column() {
            return Some(index + 1);
        }
        if byte == b'\n' {
            line += 1;
            column = 1;
        } else {
            column += 1;
        }
    }
    None
}

fn js_consumer_create_unknown_field(payload: &[u8]) -> Option<String> {
    const TOP: [&str; 4] = ["stream_name", "config", "action", "pedantic"];
    const CONFIG: [&str; 35] = [
        "durable_name",
        "name",
        "description",
        "deliver_policy",
        "opt_start_seq",
        "opt_start_time",
        "ack_policy",
        "ack_wait",
        "max_deliver",
        "backoff",
        "filter_subject",
        "filter_subjects",
        "replay_policy",
        "rate_limit_bps",
        "sample_freq",
        "max_waiting",
        "max_ack_pending",
        "flow_control",
        "headers_only",
        "max_batch",
        "max_expires",
        "max_bytes",
        "deliver_subject",
        "deliver_group",
        "idle_heartbeat",
        "inactive_threshold",
        "num_replicas",
        "mem_storage",
        "direct",
        "sourcing",
        "metadata",
        "pause_until",
        "priority_groups",
        "priority_policy",
        "priority_timeout",
    ];
    let ordered = serde_json::from_slice::<JsOrderedJsonObject>(payload).ok()?;
    for (key, raw) in ordered.0 {
        if key.eq_ignore_ascii_case("config") {
            if let Ok(nested) = serde_json::from_str::<JsOrderedJsonObject>(raw.get()) {
                for (config_key, _) in nested.0 {
                    if !CONFIG
                        .iter()
                        .any(|allowed| config_key.eq_ignore_ascii_case(allowed))
                    {
                        return Some(config_key);
                    }
                }
            }
            continue;
        }
        if !TOP.iter().any(|allowed| key.eq_ignore_ascii_case(allowed)) {
            return Some(key);
        }
    }
    None
}

fn js_ordered_raw_value<'a>(ordered: &'a [(String, Box<RawValue>)], key: &str) -> Option<&'a str> {
    ordered
        .iter()
        .rev()
        .find(|(name, _)| name.eq_ignore_ascii_case(key))
        .map(|(_, raw)| raw.get())
}

fn js_go_time_quote(value: &str) -> String {
    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push('"');
    for ch in value.chars() {
        if ch == '"' || ch == '\\' {
            quoted.push('\\');
        }
        quoted.push(ch);
    }
    quoted.push('"');
    quoted
}

fn js_days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
        2 => 28,
        _ => 0,
    }
}

fn js_go_rfc3339_parse_error(value: &str) -> Option<String> {
    const LAYOUT: &str = "2006-01-02T15:04:05Z07:00";
    let bytes = value.as_bytes();
    let cannot = |index: usize, layout: &str| -> String {
        let remainder = value.get(index..).unwrap_or("");
        format!(
            "parsing time {} as {}: cannot parse {} as {}",
            js_go_time_quote(value),
            js_go_time_quote(LAYOUT),
            js_go_time_quote(remainder),
            js_go_time_quote(layout)
        )
    };
    let message = |message: &str| -> String {
        format!("parsing time {}: {}", js_go_time_quote(value), message)
    };
    let mut index = 0usize;
    let take_digits = |index: &mut usize, count: usize| -> bool {
        let end = *index + count;
        if end > bytes.len() || !bytes[*index..end].iter().all(|byte| byte.is_ascii_digit()) {
            return false;
        }
        *index = end;
        true
    };
    let year_start = index;
    if !take_digits(&mut index, 4) {
        return Some(cannot(index, "2006"));
    }
    let year = value[year_start..index].parse::<i64>().unwrap_or(0);
    for (separator, next_layout, width) in [(b'-', "01", 2usize), (b'-', "02", 2usize)] {
        if bytes.get(index) != Some(&separator) {
            return Some(cannot(index, &(separator as char).to_string()));
        }
        index += 1;
        if !take_digits(&mut index, width) {
            return Some(cannot(index, next_layout));
        }
    }
    // The two loop iterations above consumed month and day in order; re-read
    // them from the fixed positions for range validation.
    let month_start = 5usize;
    let day_start = 8usize;
    let month = value[month_start..month_start + 2]
        .parse::<i64>()
        .unwrap_or(0);
    let day = value[day_start..day_start + 2].parse::<i64>().unwrap_or(0);
    if bytes.get(index) != Some(&b'T') {
        return Some(cannot(index, "T"));
    }
    index += 1;
    let hour_start = index;
    if !take_digits(&mut index, 2) {
        return Some(cannot(index, "15"));
    }
    let hour = value[hour_start..index].parse::<i64>().unwrap_or(0);
    if bytes.get(index) != Some(&b':') {
        return Some(cannot(index, ":"));
    }
    index += 1;
    let minute_start = index;
    if !take_digits(&mut index, 2) {
        return Some(cannot(index, "04"));
    }
    let minute = value[minute_start..index].parse::<i64>().unwrap_or(0);
    if bytes.get(index) != Some(&b':') {
        return Some(cannot(index, ":"));
    }
    index += 1;
    let second_start = index;
    if !take_digits(&mut index, 2) {
        return Some(cannot(index, "05"));
    }
    let second = value[second_start..index].parse::<i64>().unwrap_or(0);
    if matches!(bytes.get(index).copied(), Some(b'.' | b','))
        && bytes.get(index + 1).is_some_and(u8::is_ascii_digit)
    {
        index += 1;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
    }
    let zone_start = index;
    match bytes.get(index).copied() {
        Some(b'Z') => index += 1,
        Some(b'+' | b'-') => {
            index += 1;
            if !take_digits(&mut index, 2) || bytes.get(index) != Some(&b':') {
                return Some(cannot(zone_start, "Z07:00"));
            }
            index += 1;
            if !take_digits(&mut index, 2) {
                return Some(cannot(zone_start, "Z07:00"));
            }
        }
        _ => return Some(cannot(index, "Z07:00")),
    }
    if !(1..=12).contains(&month) {
        return Some(message("month out of range"));
    }
    if day < 1 || day > js_days_in_month(year, month) {
        return Some(message("day out of range"));
    }
    if hour > 23 {
        return Some(message("hour out of range"));
    }
    if minute > 59 {
        return Some(message("minute out of range"));
    }
    if second > 59 {
        return Some(message("second out of range"));
    }
    if index < bytes.len() {
        let remainder = value.get(index..).unwrap_or("");
        return Some(message(&format!(
            "extra text: {}",
            js_go_time_quote(remainder)
        )));
    }
    None
}

fn js_validate_consumer_config_types(config: &JsOrderedJsonObject) -> Option<String> {
    for (key, raw) in &config.0 {
        let name = key.to_ascii_lowercase();
        let value: Value = match serde_json::from_str(raw.get()) {
            Ok(value) => value,
            Err(_) => continue,
        };
        if value.is_null() {
            // Go's encoding/json treats null into non-pointer fields as a no-op.
            continue;
        }
        let path = format!("CreateConsumerRequest.config.{name}");
        let kind = js_json_go_kind(&value);
        let scalar = |go_type: &str, number_literal: bool| -> String {
            let described = if number_literal && value.is_number() {
                format!("number {}", raw.get())
            } else {
                kind.to_owned()
            };
            format!(
                "json: cannot unmarshal {described} into Go struct field {path} of type {go_type}"
            )
        };
        match name.as_str() {
            "durable_name" | "name" | "description" | "filter_subject" | "deliver_subject"
            | "deliver_group" | "sample_freq" => {
                if !value.is_string() {
                    return Some(scalar("string", false));
                }
            }
            "flow_control" | "headers_only" | "mem_storage" | "direct" | "sourcing" => {
                if !value.is_boolean() {
                    return Some(scalar("bool", false));
                }
            }
            "max_deliver" | "max_waiting" | "max_ack_pending" | "max_batch" | "max_bytes"
            | "num_replicas" => {
                if value.as_i64().is_none() {
                    return Some(scalar("int", true));
                }
            }
            "ack_wait" | "max_expires" | "idle_heartbeat" | "inactive_threshold"
            | "priority_timeout" => {
                if value.as_i64().is_none() {
                    return Some(scalar("time.Duration", true));
                }
            }
            "opt_start_seq" | "rate_limit_bps" => {
                if value.as_u64().is_none() {
                    return Some(scalar("uint64", true));
                }
            }
            "opt_start_time" | "pause_until" => {
                if let Value::String(text) = &value {
                    if let Some(error) = js_go_rfc3339_parse_error(text) {
                        return Some(error);
                    }
                } else {
                    return Some(scalar("time.Time", false));
                }
            }
            "filter_subjects" | "priority_groups" => {
                let Value::Array(values) = &value else {
                    return Some(scalar("[]string", false));
                };
                for (index, element) in values.iter().enumerate() {
                    if element.is_null() || element.is_string() {
                        continue;
                    }
                    let element_kind = js_json_go_kind(element);
                    return Some(format!(
                        "json: cannot unmarshal {element_kind} into {path}.{index} of type string"
                    ));
                }
            }
            "backoff" => {
                let Value::Array(values) = &value else {
                    return Some(scalar("[]time.Duration", false));
                };
                for (index, element) in values.iter().enumerate() {
                    if element.is_null() || element.as_i64().is_some() {
                        continue;
                    }
                    let described = if element.is_number() {
                        format!(
                            "number {}",
                            serde_json::to_string(element).unwrap_or_default()
                        )
                    } else {
                        js_json_go_kind(element).to_owned()
                    };
                    return Some(format!(
                        "json: cannot unmarshal {described} into {path}.{index} of type time.Duration"
                    ));
                }
            }
            "metadata" => {
                let Value::Object(map) = &value else {
                    return Some(scalar("map[string]string", false));
                };
                for (map_key, element) in map {
                    if element.is_null() || element.is_string() {
                        continue;
                    }
                    let element_kind = js_json_go_kind(element);
                    return Some(format!(
                        "json: cannot unmarshal {element_kind} into Go struct field {path}.{map_key} of type string"
                    ));
                }
            }
            _ => {}
        }
    }
    None
}

fn js_pull_request_heartbeat_too_large(request: &Value) -> bool {
    let heartbeat = request
        .get("idle_heartbeat")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let expires = request.get("expires").and_then(Value::as_i64).unwrap_or(0);
    // Upstream compares time.Duration values using Go's wrapping int64
    // multiplication after checking that the heartbeat is positive.
    heartbeat > 0 && heartbeat.wrapping_mul(2) > expires
}

fn js_pull_request_priority_out_of_range(request: &Value) -> bool {
    let priority = request.get("priority").and_then(Value::as_i64).unwrap_or(0);
    !(0..=9).contains(&priority)
}

fn js_pull_request_priority_validation_error(
    request: &Value,
    config: &Value,
    is_json_object: bool,
) -> Option<&'static str> {
    let policy = config
        .get("priority_policy")
        .and_then(Value::as_str)
        .unwrap_or("none");
    let overflow = policy == "overflow";
    let pinned = policy == "pinned_client";
    let min_pending = request
        .get("min_pending")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let min_ack_pending = request
        .get("min_ack_pending")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    if (min_pending != 0 || min_ack_pending != 0) && !overflow {
        return Some("Not a Overflow Priority consumer");
    }
    let id = request.get("id").and_then(Value::as_str).unwrap_or("");
    if !id.is_empty() && !pinned {
        return Some("Not a Pinned Client Priority consumer");
    }
    if js_pull_request_priority_out_of_range(request) {
        return Some("Priority must be between 0 and 9");
    }
    if is_json_object && policy != "none" {
        let group = request.get("group").and_then(Value::as_str).unwrap_or("");
        if group.is_empty() {
            return Some("Priority Group missing");
        }
        let configured = config
            .get("priority_groups")
            .and_then(Value::as_array)
            .is_some_and(|groups| groups.iter().any(|value| value.as_str() == Some(group)));
        if !configured {
            return Some("Invalid Priority Group");
        }
    }
    None
}

fn js_consumer_next(
    state: &mut State,
    stream_name: &str,
    consumer_name: &str,
    reply: Option<&str>,
    payload: &[u8],
    allow_wait: bool,
) -> (Option<Vec<u8>>, usize, u64, bool) {
    let Some(reply) = reply.filter(|value| !value.is_empty()) else {
        return (None, 0, 0, false);
    };
    let ack_v2 = state.js_ack_format_v2;
    let ack_domain = state.jetstream_domain.clone();
    let is_push = state
        .js_streams
        .get(stream_name)
        .and_then(|stream| stream.consumers.get(consumer_name))
        .and_then(|consumer| consumer.config.get("deliver_subject"))
        .and_then(Value::as_str)
        .is_some();
    if is_push {
        // Upstream processNextMsgRequest first rejects pull-style requests on
        // push consumers. Both MSG.NEXT and the +NXT remainder share this path.
        state.publish_internal_reply(
            reply,
            None,
            Some(b"NATS/1.0 409 Consumer is push based\r\n\r\n"),
            b"",
        );
        return (None, 0, 0, false);
    }
    let request_text = std::str::from_utf8(payload).ok().map(str::trim);
    let is_json_object = request_text.is_some_and(|text| text.starts_with('{'));
    let request: Value = if is_json_object {
        match serde_json::from_slice(payload) {
            Ok(request) => request,
            Err(error) => {
                // Go's json.Unmarshal reports EOF with this exact description;
                // processNextMsgRequest wraps it in a 400 status to the reply.
                let detail = js_go_json_syntax_error_detail(payload, &error)
                    .unwrap_or_else(|| "invalid JSON".to_owned());
                let header = format!("NATS/1.0 400 Bad Request - {detail}\r\n\r\n");
                state.publish_internal_reply(reply, None, Some(header.as_bytes()), b"");
                return (None, 0, 0, false);
            }
        }
    } else if let Some(batch) = request_text.and_then(|text| text.parse::<i64>().ok()) {
        // Upstream nextReqFromMsg trims the request; a non-JSON request is
        // parsed with strconv.Atoi as the requested batch size.
        serde_json::json!({ "batch": batch })
    } else {
        serde_json::json!({})
    };
    let ordered_type_error = serde_json::from_slice::<JsOrderedJsonObject>(payload)
        .ok()
        .and_then(|object| js_pull_request_ordered_type_error(&object.0));
    if let Some(error) = ordered_type_error.or_else(|| js_pull_request_json_type_error(&request)) {
        let header = format!("NATS/1.0 400 Bad Request - {error}\r\n\r\n");
        state.publish_internal_reply(reply, None, Some(header.as_bytes()), b"");
        return (None, 0, 0, false);
    }
    if js_pull_request_heartbeat_too_large(&request) {
        state.publish_internal_reply(
            reply,
            None,
            Some(b"NATS/1.0 400 Bad Request - heartbeat value too large\r\n\r\n"),
            b"",
        );
        return (None, 0, 0, false);
    }
    let batch = request
        .get("batch")
        .and_then(Value::as_u64)
        .unwrap_or(1)
        .clamp(1, 1000) as usize;
    let no_wait = request
        .get("no_wait")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let expires_ns = request.get("expires").and_then(Value::as_u64).unwrap_or(0);
    let idle_heartbeat = Duration::from_nanos(
        request
            .get("idle_heartbeat")
            .and_then(Value::as_u64)
            .unwrap_or(0),
    );
    let max_bytes = request
        .get("max_bytes")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let overflow_min_pending = if is_json_object {
        request
            .get("min_pending")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            .max(0)
    } else {
        0
    };
    let overflow_min_ack_pending = if is_json_object {
        request
            .get("min_ack_pending")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            .max(0)
    } else {
        0
    };
    let overflow_group = if is_json_object {
        request
            .get("group")
            .and_then(Value::as_str)
            .map(str::to_owned)
    } else {
        None
    };
    let mut bytes_left = max_bytes;
    let mut delivered_bytes = 0u64;
    let mut oversized = false;
    let now = tokio::time::Instant::now();
    let request_limits = state
        .js_streams
        .get(stream_name)
        .and_then(|stream| stream.consumers.get(consumer_name))
        .map(|consumer| {
            (
                consumer
                    .config
                    .get("max_batch")
                    .and_then(Value::as_i64)
                    .unwrap_or(0),
                consumer
                    .config
                    .get("max_expires")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                consumer
                    .config
                    .get("max_bytes")
                    .and_then(Value::as_i64)
                    .unwrap_or(0),
            )
        });
    if let Some((limit_batch, limit_expires_ns, limit_bytes)) = request_limits {
        if limit_batch > 0 && batch > limit_batch as usize {
            let header = format!("NATS/1.0 409 Exceeded MaxRequestBatch of {limit_batch}\r\n\r\n");
            state.publish_internal_reply(reply, None, Some(header.as_bytes()), b"");
            return (None, 0, 0, false);
        }
        if expires_ns > 0 && limit_expires_ns > 0 && expires_ns > limit_expires_ns {
            let header = format!(
                "NATS/1.0 409 Exceeded MaxRequestExpires of {}\r\n\r\n",
                js_go_duration_string(limit_expires_ns)
            );
            state.publish_internal_reply(reply, None, Some(header.as_bytes()), b"");
            return (None, 0, 0, false);
        }
        if max_bytes > 0 && limit_bytes > 0 && max_bytes > limit_bytes as u64 {
            let header =
                format!("NATS/1.0 409 Exceeded MaxRequestMaxBytes of {limit_bytes}\r\n\r\n");
            state.publish_internal_reply(reply, None, Some(header.as_bytes()), b"");
            return (None, 0, 0, false);
        }
    }
    let priority_error = state
        .js_streams
        .get(stream_name)
        .and_then(|stream| stream.consumers.get(consumer_name))
        .and_then(|consumer| {
            js_pull_request_priority_validation_error(&request, &consumer.config, is_json_object)
        });
    if let Some(error) = priority_error {
        let header = format!("NATS/1.0 400 Bad Request - {error}\r\n\r\n");
        state.publish_internal_reply(reply, None, Some(header.as_bytes()), b"");
        return (None, 0, 0, false);
    }
    let Some(stream) = state.js_streams.get_mut(stream_name) else {
        return (None, 0, 0, false);
    };
    let _ = js_expire_stream(stream);
    let Some(consumer_snapshot) = stream.consumers.get(consumer_name).cloned() else {
        return (None, 0, 0, false);
    };
    let max_waiting = usize::try_from(
        consumer_snapshot
            .config
            .get("max_waiting")
            .and_then(Value::as_i64)
            .unwrap_or(512)
            .max(0),
    )
    .unwrap_or(usize::MAX);
    let ack_wait = Duration::from_nanos(
        consumer_snapshot
            .config
            .get("ack_wait")
            .and_then(Value::as_u64)
            .unwrap_or(30_000_000_000),
    );
    let max_deliver = consumer_snapshot
        .config
        .get("max_deliver")
        .and_then(Value::as_i64)
        .unwrap_or(-1);
    let max_ack_pending =
        js_max_ack_pending_slots(js_consumer_max_ack_pending(&consumer_snapshot.config));
    let headers_only = consumer_snapshot
        .config
        .get("headers_only")
        .and_then(Value::as_bool)
        == Some(true);
    let last_per_subject = consumer_snapshot
        .config
        .get("deliver_policy")
        .and_then(Value::as_str)
        == Some("last_per_subject");
    let effective_skip_list: Vec<u64> = if last_per_subject {
        consumer_snapshot
            .skip_list
            .iter()
            .copied()
            .filter(|stream_seq| stream.messages.contains_key(stream_seq))
            .collect()
    } else {
        Vec::new()
    };
    let paused = js_consumer_is_paused(&consumer_snapshot);
    let mut exhausted = Vec::new();
    let mut redelivery_keys: Vec<(u64, u64)> = if paused {
        Vec::new()
    } else {
        consumer_snapshot
            .pending
            .iter()
            .filter(|(stream_seq, pending)| {
                let due = match pending.redeliver_at {
                    Some(redeliver_at) => now >= redeliver_at,
                    None => {
                        !ack_wait.is_zero()
                            && now.saturating_duration_since(pending.delivered_at)
                                >= js_pending_effective_delay(
                                    &consumer_snapshot.config,
                                    pending,
                                    ack_wait,
                                )
                    }
                };
                if due && max_deliver >= 0 && pending.deliveries >= max_deliver as u64 {
                    exhausted.push(**stream_seq);
                    false
                } else {
                    due
                }
            })
            .map(|(stream_seq, pending)| (pending.consumer_seq, *stream_seq))
            .collect()
    };
    if !exhausted.is_empty() {
        if let Some(consumer) = stream.consumers.get_mut(consumer_name) {
            for stream_seq in exhausted {
                if let Some(pending) = consumer.pending.get_mut(&stream_seq) {
                    pending.exhausted = true;
                }
            }
        }
    }
    let active_pending = stream
        .consumers
        .get(consumer_name)
        .map(|consumer| {
            consumer
                .pending
                .values()
                .filter(|pending| !pending.exhausted)
                .count()
        })
        .unwrap_or(0);
    let overflow_policy = consumer_snapshot
        .config
        .get("priority_policy")
        .and_then(Value::as_str)
        == Some("overflow");
    let overflow_cycles = overflow_policy
        && (overflow_min_pending > 0 || overflow_min_ack_pending > 0)
        && !((overflow_min_pending > 0
            && overflow_min_pending <= js_consumer_num_pending(stream, &consumer_snapshot) as i64)
            || (overflow_min_ack_pending > 0 && overflow_min_ack_pending <= active_pending as i64));
    if overflow_cycles {
        if allow_wait {
            let key = (stream_name.to_owned(), consumer_name.to_owned());
            let queued = state.js_pull_waiters.get(&key).map_or(0, VecDeque::len);
            if queued >= max_waiting {
                if idle_heartbeat.is_zero() {
                    state.publish_internal_reply(
                        reply,
                        None,
                        Some(b"NATS/1.0 409 Exceeded MaxWaiting\r\n\r\n"),
                        b"",
                    );
                }
                return (None, 0, 0, false);
            }
            let expires_at = (expires_ns > 0).then(|| {
                now.checked_add(Duration::from_nanos(expires_ns))
                    .unwrap_or(now + Duration::from_secs(86_400))
            });
            state
                .js_pull_waiters
                .entry(key)
                .or_default()
                .push_back(JsPullWaiter {
                    reply: reply.to_owned(),
                    remaining: batch,
                    remaining_bytes: if max_bytes > 0 { bytes_left } else { 0 },
                    min_pending: overflow_min_pending,
                    min_ack_pending: overflow_min_ack_pending,
                    overflow_group,
                    expires_at,
                    no_wait,
                    idle_heartbeat,
                    next_heartbeat: (!idle_heartbeat.is_zero()).then(|| now + idle_heartbeat),
                });
            if let Some(consumer) = state
                .js_streams
                .get_mut(stream_name)
                .and_then(|stream| stream.consumers.get_mut(consumer_name))
            {
                consumer.waiting_count = consumer.waiting_count.saturating_add(1);
            }
        }
        return (None, 0, 0, false);
    }
    redelivery_keys.sort_unstable();
    let redelivery_messages: Vec<JsMessage> = redelivery_keys
        .into_iter()
        .take(batch)
        .filter_map(|(_, stream_seq)| stream.messages.get(&stream_seq).cloned())
        .collect();
    let ack_none = consumer_snapshot
        .config
        .get("ack_policy")
        .and_then(Value::as_str)
        == Some("none");
    let available_ack_slots = if ack_none {
        usize::MAX
    } else {
        max_ack_pending.saturating_sub(active_pending)
    };
    let remaining = batch
        .saturating_sub(redelivery_messages.len())
        .min(available_ack_slots);
    let filters = &consumer_snapshot.filter_subjects;
    let new_messages: Vec<JsMessage> = if paused || remaining == 0 {
        Vec::new()
    } else if last_per_subject && !effective_skip_list.is_empty() {
        let mut candidates = Vec::new();
        for stream_seq in &effective_skip_list {
            if let Some(message) = stream.messages.get(stream_seq) {
                if js_subject_matches_filters(&message.subject, filters) {
                    candidates.push(message.clone());
                }
            }
        }
        for message in stream.messages.values() {
            if message.seq > consumer_snapshot.skip_resume
                && js_subject_matches_filters(&message.subject, filters)
            {
                candidates.push(message.clone());
            }
        }
        candidates.truncate(remaining);
        candidates
    } else {
        stream
            .messages
            .values()
            .filter(|message| message.seq >= consumer_snapshot.next_seq)
            .filter(|message| js_subject_matches_filters(&message.subject, filters))
            .take(remaining)
            .cloned()
            .collect()
    };
    let Some(consumer) = stream.consumers.get_mut(consumer_name) else {
        return (None, 0, 0, false);
    };
    if last_per_subject && !consumer_snapshot.skip_list.is_empty() {
        consumer.skip_list = effective_skip_list;
        if consumer.skip_list.is_empty() {
            consumer.next_seq = consumer.skip_resume.saturating_add(1);
        }
    }
    let mut deliveries: Vec<JsDelivery> = Vec::new();
    let active_pending_count = consumer
        .pending
        .values()
        .filter(|pending| !pending.exhausted)
        .count();
    for message in redelivery_messages {
        let preview_consumer_seq = consumer.delivered_consumer_seq.saturating_add(1);
        let Some(preview_pending) = consumer.pending.get(&message.seq) else {
            continue;
        };
        let preview_delivery_count = preview_pending.deliveries.saturating_add(1);
        let preview_ack_subject = ack_reply_subject(
            ack_v2.then_some(ack_domain.as_str()),
            stream_name,
            consumer_name,
            preview_delivery_count,
            message.seq,
            preview_consumer_seq,
            active_pending_count,
        );
        let (headers, data) = js_delivery_parts(&message, headers_only);
        let message_size = (message.subject.len()
            + preview_ack_subject.len()
            + headers.as_ref().map_or(0, Vec::len)
            + data.len()) as u64;
        if bytes_left > 0 {
            if message_size > bytes_left {
                oversized = true;
                break;
            }
            bytes_left -= message_size;
            delivered_bytes = delivered_bytes.saturating_add(message_size);
        }
        consumer.delivered_stream_seq = consumer.delivered_stream_seq.max(message.seq);
        consumer.delivered_consumer_seq = consumer.delivered_consumer_seq.saturating_add(1);
        consumer.last_active = Some(js_now());
        consumer.inactive_since = tokio::time::Instant::now();
        let consumer_seq = consumer.delivered_consumer_seq;
        let Some(pending) = consumer.pending.get_mut(&message.seq) else {
            continue;
        };
        pending.deliveries = pending.deliveries.saturating_add(1);
        pending.delivered_at = now;
        pending.redeliver_at = None;
        pending.consumer_seq = consumer_seq;
        deliveries.push((message.subject, headers, preview_ack_subject, data));
    }
    for message in new_messages {
        let preview_consumer_seq = consumer.delivered_consumer_seq.saturating_add(1);
        let preview_pending_count = consumer
            .pending
            .values()
            .filter(|pending| !pending.exhausted)
            .count()
            .saturating_add(1);
        let ack_subject = ack_reply_subject(
            ack_v2.then_some(ack_domain.as_str()),
            stream_name,
            consumer_name,
            1,
            message.seq,
            preview_consumer_seq,
            preview_pending_count,
        );
        let (headers, data) = js_delivery_parts(&message, headers_only);
        let message_size = (message.subject.len()
            + ack_subject.len()
            + headers.as_ref().map_or(0, Vec::len)
            + data.len()) as u64;
        if bytes_left > 0 {
            if message_size > bytes_left {
                oversized = true;
                break;
            }
            bytes_left -= message_size;
            delivered_bytes = delivered_bytes.saturating_add(message_size);
        }
        let was_snapshot = if let Some(position) = consumer
            .skip_list
            .iter()
            .position(|stream_seq| *stream_seq == message.seq)
        {
            consumer.skip_list.remove(position);
            true
        } else {
            false
        };
        if was_snapshot && consumer.skip_list.is_empty() {
            consumer.next_seq = consumer.skip_resume.saturating_add(1);
        } else {
            consumer.next_seq = message.seq.saturating_add(1);
        }
        consumer.delivered_stream_seq = consumer.delivered_stream_seq.max(message.seq);
        consumer.delivered_consumer_seq = consumer.delivered_consumer_seq.saturating_add(1);
        consumer.last_active = Some(js_now());
        consumer.inactive_since = tokio::time::Instant::now();
        let consumer_seq = consumer.delivered_consumer_seq;
        if ack_none {
            consumer.ack_floor_consumer_seq = consumer_seq;
            consumer.ack_floor_stream_seq = message.seq;
        } else {
            consumer.pending.insert(
                message.seq,
                JsPending {
                    consumer_seq,
                    first_consumer_seq: consumer_seq,
                    deliveries: 1,
                    delivered_at: now,
                    redeliver_at: None,
                    exhausted: false,
                    store_pending: true,
                },
            );
        }
        deliveries.push((message.subject, headers, ack_subject, data));
    }
    let delivered_count = deliveries.len();
    for (original_subject, headers, ack_subject, data) in deliveries {
        state.deliver_js_message(
            reply,
            &original_subject,
            &ack_subject,
            headers.as_deref(),
            &data,
        );
    }
    let immediate_no_wait = no_wait && expires_ns == 0;
    if oversized {
        let remaining = batch.saturating_sub(delivered_count);
        let header = format!(
            "NATS/1.0 409 Message Size Exceeds MaxBytes\r\nNats-Pending-Messages: {remaining}\r\nNats-Pending-Bytes: {bytes_left}\r\n\r\n"
        );
        state.publish_internal_reply(reply, None, Some(header.as_bytes()), b"");
        return (None, delivered_count, delivered_bytes, true);
    }
    if immediate_no_wait && delivered_count < batch {
        state.publish_internal_reply(reply, None, Some(b"NATS/1.0 404 No Messages\r\n\r\n"), b"");
    }
    if allow_wait && max_bytes > 0 && delivered_count >= batch && bytes_left > 0 {
        let header = format!(
            "NATS/1.0 409 Batch Completed\r\nNats-Pending-Messages: 0\r\nNats-Pending-Bytes: {bytes_left}\r\n\r\n"
        );
        state.publish_internal_reply(reply, None, Some(header.as_bytes()), b"");
        return (None, delivered_count, delivered_bytes, false);
    }
    if max_bytes > 0 && bytes_left == 0 {
        return (None, delivered_count, delivered_bytes, false);
    }
    if allow_wait && !immediate_no_wait && delivered_count < batch {
        let key = (stream_name.to_owned(), consumer_name.to_owned());
        let queued = state.js_pull_waiters.get(&key).map_or(0, VecDeque::len);
        if queued >= max_waiting {
            // Upstream suppresses the 409 when the rejected request asked
            // for idle heartbeats, so the client relies on missing heartbeat
            // detection instead of entering a hot re-request loop.
            if idle_heartbeat.is_zero() {
                state.publish_internal_reply(
                    reply,
                    None,
                    Some(b"NATS/1.0 409 Exceeded MaxWaiting\r\n\r\n"),
                    b"",
                );
            }
            return (None, delivered_count, delivered_bytes, false);
        }
        let expires_at = (expires_ns > 0).then(|| {
            now.checked_add(Duration::from_nanos(expires_ns))
                .unwrap_or(now + Duration::from_secs(86_400))
        });
        state
            .js_pull_waiters
            .entry(key)
            .or_default()
            .push_back(JsPullWaiter {
                reply: reply.to_owned(),
                remaining: batch.saturating_sub(delivered_count),
                remaining_bytes: if max_bytes > 0 { bytes_left } else { 0 },
                min_pending: 0,
                min_ack_pending: 0,
                overflow_group: None,
                expires_at,
                no_wait,
                idle_heartbeat,
                next_heartbeat: (!idle_heartbeat.is_zero()).then(|| now + idle_heartbeat),
            });
        if let Some(consumer) = state
            .js_streams
            .get_mut(stream_name)
            .and_then(|stream| stream.consumers.get_mut(consumer_name))
        {
            consumer.waiting_count = consumer.waiting_count.saturating_add(1);
        }
    }
    (None, delivered_count, delivered_bytes, false)
}

fn js_pull_overflow_waiter_blocked(
    state: &State,
    stream_name: &str,
    consumer_name: &str,
    min_pending: i64,
    min_ack_pending: i64,
) -> bool {
    if min_pending <= 0 && min_ack_pending <= 0 {
        return false;
    }
    let Some(stream) = state.js_streams.get(stream_name) else {
        return false;
    };
    let Some(consumer) = stream.consumers.get(consumer_name) else {
        return false;
    };
    let overflow = consumer
        .config
        .get("priority_policy")
        .and_then(Value::as_str)
        == Some("overflow");
    let pending_count = js_consumer_num_pending(stream, consumer) as i64;
    let ack_pending_count = consumer
        .pending
        .values()
        .filter(|pending| !pending.exhausted)
        .count() as i64;
    overflow
        && !((min_pending > 0 && min_pending <= pending_count)
            || (min_ack_pending > 0 && min_ack_pending <= ack_pending_count))
}

fn js_service_pull_waiters_for_stream(state: &mut State, stream_name: &str) {
    let consumers: Vec<String> = state
        .js_pull_waiters
        .keys()
        .filter(|(stream, _)| stream == stream_name)
        .map(|(_, consumer)| consumer.clone())
        .collect();
    for consumer_name in consumers {
        js_service_pull_waiters(state, stream_name, &consumer_name);
    }
}

fn js_service_pull_waiters(state: &mut State, stream_name: &str, consumer_name: &str) {
    let key = (stream_name.to_owned(), consumer_name.to_owned());
    let mut blocked_rotations = 0usize;
    while let Some((
        reply,
        requested,
        requested_bytes,
        min_pending,
        min_ack_pending,
        overflow_group,
    )) = state
        .js_pull_waiters
        .get(&key)
        .and_then(|queue| queue.front())
        .map(|waiter| {
            (
                waiter.reply.clone(),
                waiter.remaining,
                waiter.remaining_bytes,
                waiter.min_pending,
                waiter.min_ack_pending,
                waiter.overflow_group.clone(),
            )
        })
    {
        let queued = state.js_pull_waiters.get(&key).map_or(0, VecDeque::len);
        // Upstream delivers one message per delivery-loop iteration. When
        // several waiters are queued, a request that still has items left is
        // moved to the tail after that one message, giving round-robin
        // service. Byte-limited waiters keep their remaining byte budget on
        // each step; internal steps do not emit the terminal Batch Completed
        // status because the original request may still be requeued.
        let round_robin_step = queued > 1;
        let mut synthetic = serde_json::json!({
            "batch": if round_robin_step { 1 } else { requested },
            "max_bytes": requested_bytes
        });
        if min_pending > 0 || min_ack_pending > 0 {
            synthetic["min_pending"] = serde_json::json!(min_pending);
            synthetic["min_ack_pending"] = serde_json::json!(min_ack_pending);
            synthetic["group"] = serde_json::json!(overflow_group.unwrap_or_default());
        }
        let payload = synthetic.to_string();
        let (_, delivered, delivered_bytes, oversized) = js_consumer_next(
            state,
            stream_name,
            consumer_name,
            Some(&reply),
            payload.as_bytes(),
            false,
        );
        if delivered == 0 && !oversized {
            if queued > 1
                && js_pull_overflow_waiter_blocked(
                    state,
                    stream_name,
                    consumer_name,
                    min_pending,
                    min_ack_pending,
                )
            {
                // Upstream nextWaiting cycles a blocked Overflow request to
                // the tail, continuing through later waiters up to one full
                // queue pass before returning without delivery.
                if let Some(queue) = state.js_pull_waiters.get_mut(&key) {
                    if let Some(front) = queue.pop_front() {
                        queue.push_back(front);
                    }
                }
                blocked_rotations = blocked_rotations.saturating_add(1);
                if blocked_rotations < queued {
                    continue;
                }
            }
            break;
        }
        blocked_rotations = 0;
        let mut completed = false;
        let mut terminate_no_wait = false;
        if let Some(queue) = state.js_pull_waiters.get_mut(&key) {
            if let Some(front) = queue.front_mut() {
                front.remaining = front.remaining.saturating_sub(delivered);
                let byte_limited = front.remaining_bytes > 0;
                if front.remaining_bytes > 0 {
                    front.remaining_bytes = front.remaining_bytes.saturating_sub(delivered_bytes);
                }
                if oversized || front.remaining == 0 || (byte_limited && front.remaining_bytes == 0)
                {
                    queue.pop_front();
                    completed = true;
                } else if front.no_wait {
                    queue.pop_front();
                    completed = true;
                    terminate_no_wait = true;
                } else if !front.idle_heartbeat.is_zero() {
                    front.next_heartbeat = Some(tokio::time::Instant::now() + front.idle_heartbeat);
                }
            }
        }
        if !completed {
            if round_robin_step {
                if let Some(queue) = state.js_pull_waiters.get_mut(&key) {
                    if let Some(front) = queue.pop_front() {
                        queue.push_back(front);
                    }
                }
                continue;
            }
            break;
        }
        if let Some(consumer) = state
            .js_streams
            .get_mut(stream_name)
            .and_then(|stream| stream.consumers.get_mut(consumer_name))
        {
            consumer.waiting_count = consumer.waiting_count.saturating_sub(1);
        }
        if terminate_no_wait {
            state.publish_internal_reply(
                &reply,
                None,
                Some(b"NATS/1.0 404 No Messages\r\n\r\n"),
                b"",
            );
            break;
        }
    }
}

fn js_expire_pull_waiters(state: &mut State) {
    let now = tokio::time::Instant::now();
    let keys: Vec<(String, String)> = state.js_pull_waiters.keys().cloned().collect();
    for key in keys {
        let mut expired = Vec::new();
        let mut remove_key = false;
        if let Some(queue) = state.js_pull_waiters.get_mut(&key) {
            queue.retain(|waiter| {
                if waiter
                    .expires_at
                    .is_some_and(|expires_at| now >= expires_at)
                {
                    expired.push((
                        waiter.reply.clone(),
                        waiter.remaining,
                        waiter.remaining_bytes,
                    ));
                    false
                } else {
                    true
                }
            });
            remove_key = queue.is_empty();
        }
        if remove_key {
            state.js_pull_waiters.remove(&key);
        }
        if !expired.is_empty() {
            if let Some(consumer) = state
                .js_streams
                .get_mut(&key.0)
                .and_then(|stream| stream.consumers.get_mut(&key.1))
            {
                consumer.waiting_count = consumer.waiting_count.saturating_sub(expired.len());
                consumer.inactive_since = now;
            }
        }
        for (reply, remaining, pending_bytes) in expired {
            let header = js_pull_request_timeout_header(remaining, pending_bytes);
            state.publish_internal_reply(&reply, None, Some(header.as_bytes()), b"");
        }
    }
}

fn js_pull_request_timeout_header(remaining: usize, pending_bytes: u64) -> String {
    format!(
        "NATS/1.0 408 Request Timeout\r\nNats-Pending-Messages: {remaining}\r\nNats-Pending-Bytes: {pending_bytes}\r\n\r\n"
    )
}

fn js_send_pull_waiters_heartbeats(state: &mut State) {
    let now = tokio::time::Instant::now();
    let mut due = Vec::new();
    let keys: Vec<(String, String)> = state.js_pull_waiters.keys().cloned().collect();
    for key in keys {
        let (last_consumer, last_stream) = state
            .js_streams
            .get(&key.0)
            .and_then(|stream| stream.consumers.get(&key.1))
            .map(|consumer| {
                (
                    consumer.delivered_consumer_seq,
                    consumer.delivered_stream_seq,
                )
            })
            .unwrap_or((0, 0));
        if let Some(queue) = state.js_pull_waiters.get_mut(&key) {
            for waiter in queue.iter_mut() {
                if waiter.idle_heartbeat.is_zero() {
                    continue;
                }
                let Some(next_heartbeat) = waiter.next_heartbeat else {
                    waiter.next_heartbeat = Some(now + waiter.idle_heartbeat);
                    continue;
                };
                if now >= next_heartbeat {
                    due.push((waiter.reply.clone(), last_consumer, last_stream));
                    waiter.next_heartbeat = Some(now + waiter.idle_heartbeat);
                }
            }
        }
    }
    for (reply, last_consumer, last_stream) in due {
        let header = format!(
            "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: {last_consumer}\r\nNats-Last-Stream: {last_stream}\r\n\r\n"
        );
        state.publish_internal_reply(&reply, None, Some(header.as_bytes()), b"");
    }
}

fn js_consumer_idle_heartbeat(config: &Value) -> Duration {
    Duration::from_nanos(
        config
            .get("idle_heartbeat")
            .and_then(Value::as_u64)
            .unwrap_or(0),
    )
}

// Upstream delivery loop creates an `ackFlowControlEOSDelay` (1s) timer for
// AckFlowControl consumers whose idle heartbeat is longer than that delay. Each
// delivery resets it; when it fires for an active consumer with pending
// messages and no outstanding flow-control request, a FlowControl Request is
// sent and the idle heartbeat is reset to a full interval.
fn js_push_flow_control_eos(state: &mut State) {
    let now = tokio::time::Instant::now();
    let mut due = Vec::new();
    for (stream_name, stream) in state.js_streams.iter_mut() {
        for (consumer_name, consumer) in stream.consumers.iter_mut() {
            let Some(deadline) = consumer.flow_eos_deadline else {
                continue;
            };
            if now < deadline {
                continue;
            }
            consumer.flow_eos_deadline = None;
            let deliver_subject = consumer
                .config
                .get("deliver_subject")
                .and_then(Value::as_str)
                .map(str::to_owned);
            if consumer.config.get("ack_policy").and_then(Value::as_str) != Some("flow_control")
                || consumer.pending.is_empty()
                || consumer.flow_fc_id.is_some()
            {
                continue;
            }
            let Some(deliver_subject) = deliver_subject else {
                continue;
            };
            due.push((stream_name.clone(), consumer_name.clone(), deliver_subject));
        }
    }
    for (stream_name, consumer_name, deliver_subject) in due {
        if !js_has_delivery_interest(state, &deliver_subject) {
            continue;
        }
        let ack_v2 = state.js_ack_format_v2;
        let domain = state.jetstream_domain.clone();
        let fc_subject = {
            let Some(consumer) = state
                .js_streams
                .get_mut(&stream_name)
                .and_then(|stream| stream.consumers.get_mut(&consumer_name))
            else {
                continue;
            };
            if consumer.flow_fc_id.is_some() || consumer.pending.is_empty() {
                None
            } else {
                let subject =
                    js_push_flow_control_subject(ack_v2, &domain, &stream_name, &consumer_name);
                consumer.flow_fc_id = Some(subject.clone());
                consumer.flow_fc_bytes = consumer.flow_pending_bytes;
                Some(subject)
            }
        };
        if let Some(fc_subject) = fc_subject {
            state.publish_internal_reply(
                &deliver_subject,
                Some(&fc_subject),
                Some(b"NATS/1.0 100 FlowControl Request\r\n\r\n"),
                b"",
            );
            if let Some(consumer) = state
                .js_streams
                .get_mut(&stream_name)
                .and_then(|stream| stream.consumers.get_mut(&consumer_name))
            {
                let heartbeat = js_consumer_idle_heartbeat(&consumer.config);
                if !heartbeat.is_zero() {
                    consumer.next_push_heartbeat = Some(tokio::time::Instant::now() + heartbeat);
                }
            }
        }
    }
}

fn js_push_heartbeats(state: &mut State) {
    let now = tokio::time::Instant::now();
    let mut due = Vec::new();
    for (stream_name, stream) in state.js_streams.iter_mut() {
        for (consumer_name, consumer) in stream.consumers.iter_mut() {
            let Some(deliver_subject) = consumer
                .config
                .get("deliver_subject")
                .and_then(Value::as_str)
            else {
                continue;
            };
            let heartbeat = js_consumer_idle_heartbeat(&consumer.config);
            if heartbeat.is_zero() {
                continue;
            }
            let deliver_subject = deliver_subject.to_owned();
            let next = *consumer.next_push_heartbeat.get_or_insert(now + heartbeat);
            if now >= next {
                let ack_flow_control_pending =
                    consumer.config.get("ack_policy").and_then(Value::as_str)
                        == Some("flow_control")
                        && !consumer.pending.is_empty();
                due.push((
                    stream_name.clone(),
                    consumer_name.clone(),
                    deliver_subject,
                    consumer.delivered_consumer_seq,
                    consumer.delivered_stream_seq,
                    consumer.flow_fc_id.clone(),
                    ack_flow_control_pending,
                ));
                consumer.next_push_heartbeat = Some(now + heartbeat);
            }
        }
    }
    for (
        stream_name,
        consumer_name,
        deliver_subject,
        last_consumer,
        last_stream,
        flow_fc_id,
        ack_flow_control_pending,
    ) in due
    {
        if !js_has_delivery_interest(state, &deliver_subject) {
            continue;
        }
        let mut header = format!(
            "NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: {last_consumer}\r\nNats-Last-Stream: {last_stream}\r\n"
        );
        if let Some(fc_id) = flow_fc_id.as_deref() {
            header.push_str(&format!("Nats-Consumer-Stalled: {fc_id}\r\n"));
        }
        header.push_str("\r\n");
        state.publish_internal_reply(&deliver_subject, None, Some(header.as_bytes()), b"");
        // Upstream sends flow control on each idle heartbeat while an
        // AckFlowControl consumer still has pending deliveries and no
        // outstanding flow-control request.
        if !ack_flow_control_pending || flow_fc_id.is_some() {
            continue;
        }
        let ack_v2 = state.js_ack_format_v2;
        let domain = state.jetstream_domain.clone();
        let fc_subject = {
            let Some(consumer) = state
                .js_streams
                .get_mut(&stream_name)
                .and_then(|stream| stream.consumers.get_mut(&consumer_name))
            else {
                continue;
            };
            if consumer.flow_fc_id.is_some()
                || consumer.pending.is_empty()
                || consumer.config.get("ack_policy").and_then(Value::as_str) != Some("flow_control")
            {
                None
            } else {
                let subject =
                    js_push_flow_control_subject(ack_v2, &domain, &stream_name, &consumer_name);
                consumer.flow_fc_id = Some(subject.clone());
                consumer.flow_fc_bytes = consumer.flow_pending_bytes;
                Some(subject)
            }
        };
        if let Some(fc_subject) = fc_subject {
            state.publish_internal_reply(
                &deliver_subject,
                Some(&fc_subject),
                Some(b"NATS/1.0 100 FlowControl Request\r\n\r\n"),
                b"",
            );
        }
    }
}

fn js_push_flow_control_subject(
    ack_v2: bool,
    domain: &str,
    stream_name: &str,
    consumer_name: &str,
) -> String {
    const DIGITS: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut value = rand::thread_rng().next_u64();
    let mut suffix = String::new();
    for _ in 0..4 {
        suffix.push(DIGITS[usize::try_from(value % 62).unwrap_or(0)] as char);
        value /= 62;
    }
    if ack_v2 {
        let domain = if domain.is_empty() { "_" } else { domain };
        let account_hash = js_account_hash("$G");
        format!("$JS.FC.{domain}.{account_hash}.{stream_name}.{consumer_name}.{suffix}")
    } else {
        format!("$JS.FC.{stream_name}.{consumer_name}.{suffix}")
    }
}

fn js_push_flow_deliver_account(
    state: &mut State,
    stream_name: &str,
    consumer_name: &str,
    deliver_subject: &str,
    message_size: i64,
    pending_after: usize,
) {
    let ack_v2 = state.js_ack_format_v2;
    let domain = state.jetstream_domain.clone();
    let flow_fc_subject = {
        let Some(consumer) = state
            .js_streams
            .get_mut(stream_name)
            .and_then(|stream| stream.consumers.get_mut(consumer_name))
        else {
            return;
        };
        if !consumer.flow_control || consumer.flow_limit_bytes <= 0 {
            return;
        }
        let ack_flow_control =
            consumer.config.get("ack_policy").and_then(Value::as_str) == Some("flow_control");
        let max_ack_pending = js_consumer_max_ack_pending(&consumer.config);
        let pending_full = ack_flow_control
            && max_ack_pending > 0
            && consumer.pending.len().saturating_sub(pending_after) >= max_ack_pending as usize;
        consumer.flow_pending_bytes = consumer.flow_pending_bytes.saturating_add(message_size);
        if consumer.flow_fc_id.is_some() {
            if consumer
                .flow_pending_bytes
                .saturating_sub(consumer.flow_fc_bytes)
                >= consumer.flow_window_bytes
            {
                consumer.flow_fc_bytes = consumer.flow_fc_bytes.saturating_add(message_size);
            }
            None
        } else if consumer.flow_pending_bytes > consumer.flow_window_bytes / 2 || pending_full {
            let subject = js_push_flow_control_subject(ack_v2, &domain, stream_name, consumer_name);
            consumer.flow_fc_id = Some(subject.clone());
            consumer.flow_fc_bytes = consumer.flow_pending_bytes;
            Some(subject)
        } else {
            None
        }
    };
    if let Some(fc_subject) = flow_fc_subject {
        state.publish_internal_reply(
            deliver_subject,
            Some(&fc_subject),
            Some(b"NATS/1.0 100 FlowControl Request\r\n\r\n"),
            b"",
        );
    }
}

// Upstream `processFlowControl` calls `processAckMsg(lsseq, ldseq, 1, "", false)`
// for AckFlowControl consumers. That path is AckAll: it advances the floors to
// the response headers, drops every pending entry at or below Last-Stream and
// falls back to the delivered position when nothing remains pending.
fn js_flow_control_ack_all(
    consumer: &mut JsConsumer,
    stream_seq: u64,
    consumer_seq: u64,
) -> Option<Vec<u64>> {
    if consumer_seq <= consumer.ack_floor_consumer_seq
        || stream_seq <= consumer.ack_floor_stream_seq
    {
        return None;
    }
    let effective_consumer_seq = consumer
        .pending
        .get(&stream_seq)
        .map_or(consumer_seq, |pending| pending.consumer_seq);
    consumer.ack_floor_consumer_seq = effective_consumer_seq;
    consumer.ack_floor_stream_seq = stream_seq;
    let removed: Vec<u64> = consumer
        .pending
        .keys()
        .copied()
        .filter(|seq| *seq <= stream_seq)
        .collect();
    for seq in &removed {
        consumer.pending.remove(seq);
    }
    if consumer.pending.is_empty() {
        consumer.ack_floor_consumer_seq = consumer.delivered_consumer_seq;
        consumer.ack_floor_stream_seq = consumer.delivered_stream_seq;
    }
    consumer.ack_last_active = Some(js_now());
    Some(removed)
}

fn js_flow_control(state: &mut State, subject: &str, headers: Option<&[u8]>) {
    let tokens: Vec<&str> = subject.split('.').collect();
    let (stream_name, consumer_name) = match tokens.as_slice() {
        ["$JS", "FC", stream, consumer, _] => (*stream, *consumer),
        ["$JS", "FC", _domain, _account, stream, consumer, _] => (*stream, *consumer),
        _ => return,
    };
    let last_consumer = js_header_value(headers, "Nats-Last-Consumer")
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(0);
    let last_stream = js_header_value(headers, "Nats-Last-Stream")
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(0);
    let mut retention_acked = Vec::new();
    let matched = {
        let Some(consumer) = state
            .js_streams
            .get_mut(stream_name)
            .and_then(|stream| stream.consumers.get_mut(consumer_name))
        else {
            return;
        };
        if consumer.flow_fc_id.as_deref() != Some(subject) {
            return;
        }
        consumer.flow_pending_bytes = consumer
            .flow_pending_bytes
            .saturating_sub(consumer.flow_fc_bytes)
            .max(0);
        consumer.flow_fc_bytes = 0;
        consumer.flow_fc_id = None;
        if consumer.flow_window_bytes < consumer.flow_limit_bytes {
            consumer.flow_window_bytes = consumer
                .flow_window_bytes
                .saturating_mul(2)
                .min(consumer.flow_limit_bytes);
        }
        if consumer.config.get("ack_policy").and_then(Value::as_str) == Some("flow_control")
            && last_stream > 0
        {
            let consumer_seq = if last_consumer <= 0 {
                0
            } else {
                last_consumer as u64
            };
            if let Some(removed) =
                js_flow_control_ack_all(consumer, last_stream as u64, consumer_seq)
            {
                retention_acked = removed;
                retention_acked.push(last_stream as u64);
            }
        }
        true
    };
    if matched {
        for seq in retention_acked {
            js_remove_interest_message_if_acked(state, stream_name, seq);
        }
        js_push_deliver(state, stream_name, consumer_name);
    }
}

fn js_delivery_parts(message: &JsMessage, headers_only: bool) -> (Option<Vec<u8>>, Vec<u8>) {
    if !headers_only {
        return (message.headers.clone(), message.data.clone());
    }
    // Upstream `convertToHeadersOnly` truncates the final CRLF pair, appends
    // `Nats-Msg-Size: <original payload bytes>` and delivers no payload.
    let mut headers = match message.headers.as_deref() {
        Some(raw) if raw.len() >= 2 && raw.ends_with(b"\r\n\r\n") => raw[..raw.len() - 2].to_vec(),
        Some(raw) if !raw.is_empty() => raw.to_vec(),
        _ => b"NATS/1.0\r\n".to_vec(),
    };
    headers.extend_from_slice(format!("Nats-Msg-Size: {}\r\n\r\n", message.data.len()).as_bytes());
    (Some(headers), Vec::new())
}

fn js_ack_wait_duration(config: &Value) -> Duration {
    if matches!(
        config.get("ack_policy").and_then(Value::as_str),
        Some("none" | "flow_control")
    ) {
        return Duration::ZERO;
    }
    Duration::from_nanos(
        config
            .get("ack_wait")
            .and_then(Value::as_u64)
            .unwrap_or(30_000_000_000),
    )
}

fn js_consumer_backoff_delays(config: &Value) -> Vec<Duration> {
    config
        .get("backoff")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_u64)
                .map(Duration::from_nanos)
                .collect()
        })
        .unwrap_or_default()
}

fn js_pending_effective_delay(config: &Value, pending: &JsPending, ack_wait: Duration) -> Duration {
    let backoff = js_consumer_backoff_delays(config);
    if backoff.is_empty() {
        return ack_wait;
    }
    let index = usize::try_from(pending.deliveries.saturating_sub(1))
        .unwrap_or(usize::MAX)
        .min(backoff.len() - 1);
    backoff[index]
}

fn js_pending_due(
    pending: &JsPending,
    now: tokio::time::Instant,
    config: &Value,
    ack_wait: Duration,
) -> bool {
    // Upstream checkPending returns without scheduling when AckWait is zero,
    // which is always the case for AckFlowControl consumers.
    if ack_wait.is_zero() {
        return false;
    }
    match pending.redeliver_at {
        Some(redeliver_at) => now >= redeliver_at,
        None => {
            let delay = js_pending_effective_delay(config, pending, ack_wait);
            now.saturating_duration_since(pending.delivered_at) >= delay
        }
    }
}

fn js_has_delivery_interest(state: &State, subject: &str) -> bool {
    state
        .subs
        .values()
        .any(|subscription| subject_matches_filter(subject, &subscription.subject))
}

async fn js_push_maintenance_loop(shared: Arc<ServerShared>, mut shutdown: watch::Receiver<bool>) {
    // Upstream starts one timer per pending delivery (`trackPending` ->
    // `resetPtmr`). The single-node memory implementation uses a bounded
    // ticker to locate due push pending entries, then reuses the same
    // `js_push_deliver` path as immediate NAK and ACK-triggered refill.
    let mut ticker = tokio::time::interval(Duration::from_millis(10));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = shutdown.wait_for(|value| *value) => break,
            _ = ticker.tick() => {
                let mut state = lock_state(&shared.state);
                let file_delivery_before = js_file_delivery_revision(&state);
                let expired = js_expire_streams_background(&mut state);
                let fired = js_fire_due_schedules(&mut state);
                js_push_redeliver_due(&mut state);
                js_wake_unpaused_consumers(&mut state);
                js_expire_pull_waiters(&mut state);
                let stream_names: Vec<String> = state.js_streams.keys().cloned().collect();
                for stream_name in stream_names {
                    js_service_pull_waiters_for_stream(&mut state, &stream_name);
                }
                js_send_pull_waiters_heartbeats(&mut state);
                js_push_flow_control_eos(&mut state);
                js_push_heartbeats(&mut state);
                js_push_rate_wake(&mut state);
                let inactive_removed = js_expire_inactive_consumers(&mut state);
                let file_delivery_changed =
                    js_file_delivery_revision(&state) != file_delivery_before;
                if expired
                    || fired
                    || inactive_removed
                    || file_delivery_changed
                    || (state.file_persist_pending
                        && state
                            .file_persist_retry_at
                            .is_none_or(|retry_at| tokio::time::Instant::now() >= retry_at))
                {
                    state.persist_file_streams();
                }
            }
        }
    }
}

fn js_expire_streams_background(state: &mut State) -> bool {
    let mut expired = false;
    let mut sdm_pushes: Vec<(String, String)> = Vec::new();
    for (name, stream) in state.js_streams.iter_mut() {
        let before_len = stream.messages.len();
        let before_last = stream.last_seq;
        let before_next = stream.next_seq;
        for subject in js_expire_stream(stream) {
            sdm_pushes.push((name.clone(), subject));
        }
        if stream.messages.len() != before_len
            || stream.last_seq != before_last
            || stream.next_seq != before_next
        {
            expired = true;
        }
    }
    for (name, subject) in sdm_pushes {
        js_push_new_messages(state, &name, &subject);
    }
    expired
}

/// Background redelivery and rate wakeups can advance persisted consumer
/// projections without going through an ACK/API/publish request. Summarize
/// the fields those paths mutate for file streams so the maintenance tick can
/// persist only when delivery state actually changed instead of rewriting the
/// snapshot every 10ms.
fn js_file_delivery_revision(state: &State) -> (u64, u64, u128, u64) {
    let mut delivered_consumer = 0u64;
    let mut pending_entries = 0u64;
    let mut pending_deliveries = 0u128;
    let mut rate_state = 0u64;
    for stream in state.js_streams.values() {
        if stream.config.get("storage").and_then(Value::as_str) != Some("file") {
            continue;
        }
        for consumer in stream.consumers.values() {
            delivered_consumer = delivered_consumer.wrapping_add(consumer.delivered_consumer_seq);
            pending_entries = pending_entries.wrapping_add(consumer.pending.len() as u64);
            for pending in consumer.pending.values() {
                pending_deliveries = pending_deliveries.wrapping_add(pending.deliveries as u128);
            }
            // Rate-limited push consumers may select/reserve a message without
            // delivering it on this tick. Persist that pending selection too:
            // tokens, configured rate, wait deadline, and reserved identity.
            let mut register = |value: u64| {
                rate_state = rate_state.wrapping_mul(0x100000001b3).wrapping_add(value);
            };
            register(consumer.rate_tokens.unwrap_or(f64::NAN).to_bits());
            register(consumer.rate_bps);
            register(consumer.rate_reserved_kind.map_or(u64::MAX, u64::from));
            register(consumer.rate_reserved_seq);
            register(consumer.rate_reserved_deliveries);
            register(consumer.rate_wait_until.map_or(0, |deadline| {
                js_instant_to_unix_ms(deadline).saturating_add(1)
            }));
        }
    }
    (
        delivered_consumer,
        pending_entries,
        pending_deliveries,
        rate_state,
    )
}

fn js_push_rate_wake(state: &mut State) {
    let targets: Vec<(String, String)> = state
        .js_streams
        .iter()
        .flat_map(|(stream_name, stream)| {
            stream
                .consumers
                .iter()
                .filter(|(_, consumer)| {
                    consumer
                        .config
                        .get("deliver_subject")
                        .and_then(Value::as_str)
                        .is_some()
                        && consumer
                            .config
                            .get("rate_limit_bps")
                            .and_then(Value::as_u64)
                            .unwrap_or(0)
                            > 0
                        || consumer.rate_wait_until.is_some()
                })
                .map(|(consumer_name, _)| (stream_name.clone(), consumer_name.clone()))
        })
        .collect();
    for (stream_name, consumer_name) in targets {
        js_push_deliver(state, &stream_name, &consumer_name);
    }
}

fn js_expire_inactive_consumers(state: &mut State) -> bool {
    let now = tokio::time::Instant::now();
    let mut expired = Vec::new();
    for (stream_name, stream) in &state.js_streams {
        for (consumer_name, consumer) in &stream.consumers {
            let threshold = consumer
                .config
                .get("inactive_threshold")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let durable = consumer
                .config
                .get("durable_name")
                .and_then(Value::as_str)
                .is_some_and(|name| !name.is_empty());
            let is_pull = consumer
                .config
                .get("deliver_subject")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty);
            let push_has_interest = !is_pull
                && consumer
                    .config
                    .get("deliver_subject")
                    .and_then(Value::as_str)
                    .is_some_and(|subject| js_has_delivery_interest(state, subject));
            let effective_threshold = if threshold > 0 {
                threshold
            } else if !durable {
                5_000_000_000
            } else {
                0
            };
            // Upstream deleteNotActive keeps a pull consumer alive until the
            // latest pending message could have exhausted its AckWait, then
            // starts another full inactive threshold. Push inactivity is only
            // bounded by delivery interest.
            let threshold_duration = Duration::from_nanos(effective_threshold);
            let pending_grace_elapsed = !is_pull
                || consumer.pending.values().all(|pending| {
                    now.saturating_duration_since(pending.delivered_at)
                        >= js_ack_wait_duration(&consumer.config).saturating_add(threshold_duration)
                });
            if effective_threshold > 0
                && now.saturating_duration_since(consumer.inactive_since) >= threshold_duration
                && pending_grace_elapsed
                && !push_has_interest
            {
                expired.push((stream_name.clone(), consumer_name.clone()));
            }
        }
    }
    let removed = !expired.is_empty();
    for (stream_name, consumer_name) in expired {
        if let Some(stream) = state.js_streams.get_mut(&stream_name) {
            stream.consumers.remove(&consumer_name);
        }
        state.js_pull_waiters.remove(&(stream_name, consumer_name));
    }
    removed
}

fn js_wake_unpaused_consumers(state: &mut State) {
    let now = time::OffsetDateTime::now_utc();
    let mut targets = Vec::new();
    for (stream_name, stream) in &mut state.js_streams {
        for (consumer_name, consumer) in &mut stream.consumers {
            if consumer.pause_woken {
                continue;
            }
            if js_consumer_pause_deadline(consumer).is_some_and(|deadline| now < deadline) {
                continue;
            }
            consumer.pause_woken = true;
            if consumer
                .config
                .get("deliver_subject")
                .and_then(Value::as_str)
                .is_some()
            {
                targets.push((stream_name.clone(), consumer_name.clone()));
            }
        }
    }
    for (stream_name, consumer_name) in targets {
        js_push_deliver(state, &stream_name, &consumer_name);
    }
}

fn js_push_redeliver_due(state: &mut State) {
    let now = tokio::time::Instant::now();
    let mut targets = Vec::new();
    for (stream_name, stream) in &state.js_streams {
        for (consumer_name, consumer) in &stream.consumers {
            if !consumer.push_bound {
                continue;
            }
            let Some(deliver_subject) = consumer
                .config
                .get("deliver_subject")
                .and_then(Value::as_str)
            else {
                continue;
            };
            if !js_has_delivery_interest(state, deliver_subject) {
                continue;
            }
            let ack_wait = js_ack_wait_duration(&consumer.config);
            let due = consumer.pending.values().any(|pending| {
                !pending.exhausted && js_pending_due(pending, now, &consumer.config, ack_wait)
            });
            if due {
                targets.push((stream_name.clone(), consumer_name.clone()));
            }
        }
    }
    for (stream_name, consumer_name) in targets {
        js_push_deliver(state, &stream_name, &consumer_name);
    }
}

fn js_push_deliver(state: &mut State, stream_name: &str, consumer_name: &str) {
    let ack_v2 = state.js_ack_format_v2;
    let ack_domain = state.jetstream_domain.clone();
    let Some(stream) = state.js_streams.get_mut(stream_name) else {
        return;
    };
    let _ = js_expire_stream(stream);
    let Some(snapshot) = stream.consumers.get(consumer_name).cloned() else {
        return;
    };
    let Some(deliver_subject) = snapshot
        .config
        .get("deliver_subject")
        .and_then(Value::as_str)
        .map(str::to_owned)
    else {
        return;
    };
    if js_consumer_is_paused(&snapshot) {
        return;
    }
    // Upstream only delivers/redelivers a push consumer while it has local
    // interest in `deliver_subject` (`o.active`). Without this guard a timer
    // tick after the subscriber disconnected would advance delivered state
    // even though no client could receive the message.
    if !js_has_delivery_interest(state, &deliver_subject) {
        return;
    }
    if snapshot.flow_control
        && snapshot.flow_limit_bytes > 0
        && snapshot.flow_pending_bytes > snapshot.flow_window_bytes
    {
        return;
    }
    let Some(stream) = state.js_streams.get_mut(stream_name) else {
        return;
    };
    let filters = &snapshot.filter_subjects;
    let last_per_subject = snapshot
        .config
        .get("deliver_policy")
        .and_then(Value::as_str)
        == Some("last_per_subject");
    let effective_skip_list: Vec<u64> = if last_per_subject {
        snapshot
            .skip_list
            .iter()
            .copied()
            .filter(|stream_seq| stream.messages.contains_key(stream_seq))
            .collect()
    } else {
        Vec::new()
    };
    let ack_none = snapshot.config.get("ack_policy").and_then(Value::as_str) == Some("none");
    let headers_only = snapshot.config.get("headers_only").and_then(Value::as_bool) == Some(true);
    let now = tokio::time::Instant::now();
    let rate_limit_bps = snapshot
        .config
        .get("rate_limit_bps")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let rate_burst = snapshot.rate_burst;
    let ack_wait = js_ack_wait_duration(&snapshot.config);
    let max_deliver = snapshot
        .config
        .get("max_deliver")
        .and_then(Value::as_i64)
        .unwrap_or(-1);
    let mut exhausted = Vec::new();
    let mut due_redeliveries: Vec<(u64, JsMessage)> = snapshot
        .pending
        .iter()
        .filter_map(|(stream_seq, pending)| {
            if pending.exhausted || !js_pending_due(pending, now, &snapshot.config, ack_wait) {
                return None;
            }
            if max_deliver >= 0 && pending.deliveries >= max_deliver as u64 {
                exhausted.push(*stream_seq);
                return None;
            }
            stream
                .messages
                .get(stream_seq)
                .cloned()
                .map(|message| (*stream_seq, message))
        })
        .collect();
    // The upstream delivery goroutine selects a redelivery before calling
    // ReserveN and keeps that message in a local variable while sleeping.
    // ACK/TERM can remove its pending record during that sleep, but the
    // selected message still wakes and is delivered. Re-admit that saved
    // selection here, even when STREAM.MSG.DELETE removed the stored copy,
    // and remember whether its pending record had already disappeared.
    let mut reserved_redelivery_missing_pending = false;
    if snapshot.rate_reserved_kind == Some(0)
        && snapshot.rate_wait_until.is_some()
        && !due_redeliveries
            .iter()
            .any(|(stream_seq, _)| *stream_seq == snapshot.rate_reserved_seq)
    {
        if let Some(message) = snapshot.rate_reserved_message.clone() {
            reserved_redelivery_missing_pending =
                !snapshot.pending.contains_key(&snapshot.rate_reserved_seq);
            due_redeliveries.insert(0, (snapshot.rate_reserved_seq, message));
        }
    }
    if !exhausted.is_empty() {
        if let Some(consumer) = stream.consumers.get_mut(consumer_name) {
            for stream_seq in &exhausted {
                if let Some(pending) = consumer.pending.get_mut(stream_seq) {
                    pending.exhausted = true;
                }
            }
        }
    }
    let mut messages: Vec<JsMessage> = if last_per_subject && !effective_skip_list.is_empty() {
        let mut initial = Vec::new();
        for stream_seq in &effective_skip_list {
            if let Some(message) = stream.messages.get(stream_seq) {
                if js_subject_matches_filters(&message.subject, filters) {
                    initial.push(message.clone());
                }
            }
        }
        for message in stream.messages.values() {
            if message.seq > snapshot.skip_resume
                && js_subject_matches_filters(&message.subject, filters)
            {
                initial.push(message.clone());
            }
        }
        initial
    } else {
        stream
            .messages
            .values()
            .filter(|message| message.seq >= snapshot.next_seq)
            .filter(|message| js_subject_matches_filters(&message.subject, filters))
            .cloned()
            .collect()
    };
    if !ack_none {
        let max_ack_pending =
            js_max_ack_pending_slots(js_consumer_max_ack_pending(&snapshot.config));
        let active_pending = snapshot
            .pending
            .values()
            .filter(|pending| !pending.exhausted)
            .count()
            .saturating_sub(exhausted.len());
        messages.truncate(max_ack_pending.saturating_sub(active_pending));
    }
    // A push delivery scan advances its stream cursor past messages excluded
    // by the current filter. Preserve that cursor across a later filter
    // update, matching upstream push consumers (S109): only messages that
    // were not already scanned can become newly eligible.
    let mut skipped_cursor = snapshot.next_seq;
    let mut skipped_existing = false;
    while let Some(message) = stream.messages.get(&skipped_cursor) {
        if js_subject_matches_filters(&message.subject, filters) {
            break;
        }
        skipped_cursor = skipped_cursor.saturating_add(1);
        skipped_existing = true;
    }
    if skipped_existing {
        if let Some(consumer) = stream.consumers.get_mut(consumer_name) {
            consumer.next_seq = consumer.next_seq.max(skipped_cursor);
        }
    }
    let has_reserved_selection = snapshot.rate_wait_until.is_some()
        && snapshot.rate_reserved_kind.is_some()
        && snapshot.rate_reserved_message.is_some();
    if messages.is_empty() && due_redeliveries.is_empty() && !has_reserved_selection {
        return;
    }
    let original_new_messages = messages.len();
    let Some(consumer) = stream.consumers.get_mut(consumer_name) else {
        return;
    };
    let mut reserved_new_message: Option<JsMessage> = None;
    if let Some(wait_until) = consumer.rate_wait_until {
        if now < wait_until {
            return;
        }
        if rate_limit_bps == 0 {
            consumer.rate_wait_until = None;
            consumer.rate_reserved_kind = None;
            consumer.rate_reserved_deliveries = 0;
            consumer.rate_reserved_message = None;
        }
    }
    if rate_limit_bps > 0 {
        let had_tokens = consumer.rate_tokens.is_some();
        let mut tokens = consumer.rate_tokens.unwrap_or(rate_burst);
        let elapsed = now.saturating_duration_since(consumer.rate_last_refill);
        if had_tokens {
            tokens += elapsed.as_secs_f64() * (consumer.rate_bps as f64 / 8.0);
        }
        tokens = tokens.min(rate_burst);
        consumer.rate_last_refill = now;
        consumer.rate_bps = rate_limit_bps;
        // Upstream reserves a message and then sleeps in the same delivery
        // goroutine. That selected message keeps its place across a NAK/ACK
        // arriving during the wait: the reservation is delivered first when
        // its timer expires, and only then does the loop select newly due
        // redeliveries. Rebuild that ordering here by setting the reserved
        // new message aside before due redeliveries are considered, and by
        // rotating a reserved redelivery to the front of the due list.
        let reservation_expired =
            consumer.rate_wait_until.is_some() && consumer.rate_reserved_kind.is_some();
        if reservation_expired {
            match consumer.rate_reserved_kind {
                Some(1) => {
                    let selected_in_stream = messages
                        .iter()
                        .position(|message| message.seq == consumer.rate_reserved_seq)
                        .map(|index| messages.remove(index));
                    reserved_new_message =
                        consumer.rate_reserved_message.take().or(selected_in_stream);
                    consumer.rate_reserved_kind = None;
                    consumer.rate_reserved_seq = 0;
                    consumer.rate_reserved_deliveries = 0;
                }
                Some(0) => {
                    if let Some(index) = due_redeliveries
                        .iter()
                        .position(|(stream_seq, _)| *stream_seq == consumer.rate_reserved_seq)
                    {
                        let reserved = due_redeliveries.remove(index);
                        due_redeliveries.insert(0, reserved);
                    } else {
                        consumer.rate_reserved_kind = None;
                        consumer.rate_reserved_seq = 0;
                        consumer.rate_reserved_deliveries = 0;
                        consumer.rate_reserved_message = None;
                    }
                }
                _ => {}
            }
        }
        let original_due = due_redeliveries.len();
        let original_total = original_due + original_new_messages;
        let mut allowed_due = 0;
        let mut blocked_size: Option<f64> = None;
        for (index, (stream_seq, message)) in due_redeliveries.iter().enumerate() {
            let deliveries = snapshot
                .pending
                .get(stream_seq)
                .map(|pending| pending.deliveries.saturating_add(1))
                .unwrap_or(1);
            let preview_ack_subject = ack_reply_subject(
                ack_v2.then_some(ack_domain.as_str()),
                stream_name,
                consumer_name,
                deliveries,
                *stream_seq,
                consumer.delivered_consumer_seq + index as u64 + 1,
                original_total.saturating_sub(index + 1),
            );
            let (headers, data) = js_delivery_parts(message, headers_only);
            let message_size = (message.subject.len()
                + preview_ack_subject.len()
                + headers.as_ref().map_or(0, Vec::len)
                + data.len()) as f64;
            if tokens + 1e-9 < message_size {
                if consumer.rate_reserved_kind == Some(0)
                    && consumer.rate_reserved_seq == *stream_seq
                {
                    consumer.rate_reserved_kind = None;
                    consumer.rate_reserved_deliveries = 0;
                    consumer.rate_reserved_message = None;
                    allowed_due += 1;
                    continue;
                }
                blocked_size = Some(message_size);
                tokens -= message_size;
                consumer.rate_reserved_kind = Some(0);
                consumer.rate_reserved_seq = *stream_seq;
                consumer.rate_reserved_deliveries = deliveries;
                consumer.rate_reserved_message = Some(message.clone());
                break;
            }
            tokens -= message_size;
            allowed_due += 1;
        }
        due_redeliveries.truncate(allowed_due);
        let due_blocked = allowed_due < original_due;
        let total_after_due = due_redeliveries.len() + original_new_messages;
        let mut allowed = 0;
        if !due_blocked {
            for (index, message) in messages.iter().enumerate() {
                let (headers, data) = js_delivery_parts(message, headers_only);
                let delivery_index = due_redeliveries.len() + index;
                let preview_ack_subject = ack_reply_subject(
                    ack_v2.then_some(ack_domain.as_str()),
                    stream_name,
                    consumer_name,
                    1,
                    message.seq,
                    consumer.delivered_consumer_seq + delivery_index as u64 + 1,
                    total_after_due.saturating_sub(index + 1),
                );
                let message_size = (message.subject.len()
                    + preview_ack_subject.len()
                    + headers.as_ref().map_or(0, Vec::len)
                    + data.len()) as f64;
                if tokens + 1e-9 < message_size {
                    if consumer.rate_reserved_kind == Some(1)
                        && consumer.rate_reserved_seq == message.seq
                    {
                        consumer.rate_reserved_kind = None;
                        consumer.rate_reserved_deliveries = 0;
                        consumer.rate_reserved_message = None;
                        allowed += 1;
                        continue;
                    }
                    blocked_size = Some(message_size);
                    tokens -= message_size;
                    consumer.rate_reserved_kind = Some(1);
                    consumer.rate_reserved_seq = message.seq;
                    consumer.rate_reserved_deliveries = 0;
                    consumer.rate_reserved_message = Some(message.clone());
                    break;
                }
                tokens -= message_size;
                allowed += 1;
            }
        }
        consumer.rate_tokens = Some(tokens);
        consumer.rate_wait_until = blocked_size.map(|_| {
            let rate_bytes_per_second = rate_limit_bps as f64 / 8.0;
            now + Duration::from_secs_f64(((-tokens).max(0.0) / rate_bytes_per_second).max(0.001))
        });
        messages.truncate(allowed);
    }
    if let Some(reserved) = reserved_new_message {
        messages.insert(0, reserved);
    }
    let total_messages = messages.len() + due_redeliveries.len();
    if last_per_subject && !snapshot.skip_list.is_empty() {
        consumer.skip_list = effective_skip_list;
        if consumer.skip_list.is_empty() {
            consumer.next_seq = consumer.skip_resume.saturating_add(1);
        }
    }
    let mut deliveries: Vec<JsDelivery> = Vec::new();
    for (index, (stream_seq, message)) in due_redeliveries.into_iter().enumerate() {
        consumer.delivered_stream_seq = consumer.delivered_stream_seq.max(message.seq);
        consumer.delivered_consumer_seq = consumer.delivered_consumer_seq.saturating_add(1);
        consumer.last_active = Some(js_now());
        consumer.inactive_since = tokio::time::Instant::now();
        let consumer_seq = consumer.delivered_consumer_seq;
        if reserved_redelivery_missing_pending && stream_seq == snapshot.rate_reserved_seq {
            // Upstream trackPending re-creates its consumer-level pending
            // entry after the ACK removed it, while the memory store's
            // UpdateDelivered does not re-add a pending record for an
            // already-delivered stream sequence. Keep that distinction so
            // the later ACK does not over-advance the visible ack floor.
            consumer.pending.insert(
                stream_seq,
                JsPending {
                    consumer_seq,
                    first_consumer_seq: consumer_seq,
                    deliveries: snapshot.rate_reserved_deliveries.saturating_sub(1).max(1),
                    delivered_at: now,
                    redeliver_at: None,
                    exhausted: false,
                    store_pending: false,
                },
            );
        }
        let Some(pending) = consumer.pending.get_mut(&stream_seq) else {
            continue;
        };
        pending.consumer_seq = consumer_seq;
        pending.deliveries = pending.deliveries.saturating_add(1);
        pending.delivered_at = now;
        pending.redeliver_at = None;
        let pending_token = total_messages.saturating_sub(index + 1);
        let ack_subject = ack_reply_subject(
            ack_v2.then_some(ack_domain.as_str()),
            stream_name,
            consumer_name,
            pending.deliveries,
            message.seq,
            consumer_seq,
            pending_token,
        );
        let (headers, data) = js_delivery_parts(&message, headers_only);
        deliveries.push((message.subject, headers, ack_subject, data));
    }
    for (index, message) in messages.into_iter().enumerate() {
        let was_snapshot = if let Some(position) = consumer
            .skip_list
            .iter()
            .position(|stream_seq| *stream_seq == message.seq)
        {
            consumer.skip_list.remove(position);
            true
        } else {
            false
        };
        if was_snapshot && consumer.skip_list.is_empty() {
            consumer.next_seq = consumer.skip_resume.saturating_add(1);
        } else {
            consumer.next_seq = message.seq.saturating_add(1);
        }
        consumer.delivered_stream_seq = consumer.delivered_stream_seq.max(message.seq);
        consumer.delivered_consumer_seq = consumer.delivered_consumer_seq.saturating_add(1);
        consumer.last_active = Some(js_now());
        consumer.inactive_since = tokio::time::Instant::now();
        let consumer_seq = consumer.delivered_consumer_seq;
        if !ack_none {
            consumer.pending.insert(
                message.seq,
                JsPending {
                    consumer_seq,
                    first_consumer_seq: consumer_seq,
                    deliveries: 1,
                    delivered_at: now,
                    redeliver_at: None,
                    exhausted: false,
                    store_pending: true,
                },
            );
        } else {
            consumer.ack_floor_consumer_seq = consumer_seq;
            consumer.ack_floor_stream_seq = message.seq;
        }
        let pending_token = total_messages.saturating_sub(index + 1);
        let ack_subject = ack_reply_subject(
            ack_v2.then_some(ack_domain.as_str()),
            stream_name,
            consumer_name,
            1,
            message.seq,
            consumer_seq,
            pending_token,
        );
        let (headers, data) = js_delivery_parts(&message, headers_only);
        deliveries.push((message.subject, headers, ack_subject, data));
    }
    let delivered_any = !deliveries.is_empty();
    let delivery_count = deliveries.len();
    for (index, (original_subject, headers, ack_subject, data)) in
        deliveries.into_iter().enumerate()
    {
        let message_size = (deliver_subject.len()
            + ack_subject.len()
            + headers.as_ref().map_or(0, Vec::len)
            + data.len()) as i64;
        state.deliver_js_message(
            &deliver_subject,
            &original_subject,
            &ack_subject,
            headers.as_deref(),
            &data,
        );
        js_push_flow_deliver_account(
            state,
            stream_name,
            consumer_name,
            &deliver_subject,
            message_size,
            delivery_count.saturating_sub(index + 1),
        );
    }
    if delivered_any
        && let Some(consumer) = state
            .js_streams
            .get_mut(stream_name)
            .and_then(|stream| stream.consumers.get_mut(consumer_name))
    {
        let heartbeat = js_consumer_idle_heartbeat(&consumer.config);
        if !heartbeat.is_zero() {
            consumer.next_push_heartbeat = Some(tokio::time::Instant::now() + heartbeat);
        }
        if consumer.config.get("ack_policy").and_then(Value::as_str) == Some("flow_control")
            && heartbeat > Duration::from_secs(1)
        {
            consumer.flow_eos_deadline = Some(tokio::time::Instant::now() + Duration::from_secs(1));
        }
    }
}

fn js_push_new_messages(state: &mut State, stream_name: &str, subject: &str) {
    let names: Vec<String> = state
        .js_streams
        .get(stream_name)
        .map(|stream| {
            stream
                .consumers
                .iter()
                .filter(|(_, consumer)| {
                    consumer
                        .config
                        .get("deliver_subject")
                        .and_then(Value::as_str)
                        .is_some()
                        && js_subject_matches_filters(subject, &consumer.filter_subjects)
                })
                .map(|(name, _)| name.clone())
                .collect()
        })
        .unwrap_or_default();
    for name in names {
        js_push_deliver(state, stream_name, &name);
    }
}

fn js_trigger_push_for_subject(state: &mut State, subject: &str) {
    let targets: Vec<(String, String)> = state
        .js_streams
        .iter()
        .flat_map(|(stream_name, stream)| {
            stream
                .consumers
                .iter()
                .filter(|(_, consumer)| {
                    let Some(deliver_subject) = consumer
                        .config
                        .get("deliver_subject")
                        .and_then(Value::as_str)
                    else {
                        return false;
                    };
                    subject_matches_filter(subject, deliver_subject)
                })
                .map(|(consumer_name, _)| (stream_name.clone(), consumer_name.clone()))
        })
        .collect();
    for (stream_name, consumer_name) in targets {
        if let Some(consumer) = state
            .js_streams
            .get_mut(&stream_name)
            .and_then(|stream| stream.consumers.get_mut(&consumer_name))
        {
            consumer.push_bound = true;
        }
        js_push_deliver(state, &stream_name, &consumer_name);
    }
}

fn ack_reply_subject(
    ack_domain: Option<&str>,
    stream_name: &str,
    consumer_name: &str,
    deliveries: u64,
    stream_seq: u64,
    consumer_seq: u64,
    pending: usize,
) -> String {
    let timestamp = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    if let Some(domain) = ack_domain {
        let domain = if domain.is_empty() { "_" } else { domain };
        let account_hash = js_account_hash("$G");
        format!(
            "$JS.ACK.{domain}.{account_hash}.{stream_name}.{consumer_name}.{deliveries}.{stream_seq}.{consumer_seq}.{timestamp}.{pending}"
        )
    } else {
        format!(
            "$JS.ACK.{stream_name}.{consumer_name}.{deliveries}.{stream_seq}.{consumer_seq}.{timestamp}.{pending}"
        )
    }
}

/// Upstream `getHashSize(accountName, 8)`: each of the first eight SHA-256
/// bytes indexes the 62-character digit alphabet (`byte % 62`).
fn js_account_hash(account: &str) -> String {
    const DIGITS: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let digest = Sha256::digest(account.as_bytes());
    digest[..8]
        .iter()
        .map(|byte| DIGITS[usize::from(*byte % 62)] as char)
        .collect()
}

/// Upstream `createConsumerName` hashes `nuid.Next()` with SHA-256 and maps
/// the first eight bytes through the 62-character digit alphabet. Generate a
/// random 22-character NUID-shaped input and the same eight-character output
/// shape; the caller retries on collision.
fn js_create_consumer_name() -> String {
    const DIGITS: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut raw = [0u8; 22];
    rand::thread_rng().fill_bytes(&mut raw);
    let nuid: String = raw
        .iter()
        .map(|byte| DIGITS[usize::from(*byte % 62)] as char)
        .collect();
    let digest = Sha256::digest(nuid.as_bytes());
    digest[..8]
        .iter()
        .map(|byte| DIGITS[usize::from(*byte % 62)] as char)
        .collect()
}

/// Parses the stream name, consumer name, and stream sequence from a v1
/// (9-token) or v2 (11+ token) JetStream ACK subject. Upstream `ackReplyInfo`
/// accepts both formats regardless of the feature flag that controls which
/// format the server generates.
fn js_ack_fields(subject: &str) -> Option<(&str, &str, u64)> {
    let tokens: Vec<&str> = subject.split('.').collect();
    if (tokens.len() != 9 && tokens.len() < 11)
        || tokens.first() != Some(&"$JS")
        || tokens.get(1) != Some(&"ACK")
    {
        return None;
    }
    let offset = if tokens.len() >= 11 { 4 } else { 2 };
    let stream_name = tokens[offset];
    let consumer_name = tokens[offset + 1];
    let stream_seq = tokens[offset + 3].parse::<u64>().ok()?;
    Some((stream_name, consumer_name, stream_seq))
}

fn js_ack(state: &mut State, subject: &str, payload: &[u8], reply: Option<&str>) {
    // Upstream does not subscribe to the ACK subjects for AckFlowControl
    // consumers; acknowledgements are driven only by flow-control responses.
    let ack_fields = js_ack_fields(subject);
    if let Some((stream_name, consumer_name, _)) = &ack_fields
        && state
            .js_streams
            .get(*stream_name)
            .and_then(|stream| stream.consumers.get(*consumer_name))
            .is_some_and(|consumer| {
                consumer.config.get("ack_policy").and_then(Value::as_str) == Some("flow_control")
            })
    {
        return;
    }
    let ack_next = payload.starts_with(b"+NXT");
    let accepted_for_retention = js_ack_inner(state, subject, payload);
    if accepted_for_retention && let Some((stream_name, _, stream_seq)) = ack_fields {
        js_remove_interest_message_if_acked(state, stream_name, stream_seq);
    }
    if ack_next {
        if let Some(reply) = reply.filter(|value| !value.is_empty())
            && let Some((stream_name, consumer_name, _)) = ack_fields
        {
            // Upstream processAck handles +NXT by ACKing the pending
            // delivery and then feeding the remaining bytes into a new pull
            // request whose reply destination is the ACK publish's reply.
            let _ = js_consumer_next(
                state,
                stream_name,
                consumer_name,
                Some(reply),
                payload.get(4..).unwrap_or_default(),
                true,
            );
        }
        return;
    }
    if let Some(reply) = reply.filter(|value| !value.is_empty()) {
        state.publish_internal(reply, None, b"");
    }
}

fn js_prune_interest_messages(stream: &mut JsStream) {
    let removable: Vec<u64> = stream
        .messages
        .iter()
        .filter(|(message_seq, message)| {
            stream.consumers.values().all(|consumer| {
                !js_subject_matches_filters(&message.subject, &consumer.filter_subjects)
                    || consumer.ack_floor_stream_seq >= **message_seq
                    || (consumer.delivered_stream_seq >= **message_seq
                        && !consumer.pending.contains_key(message_seq))
            })
        })
        .map(|(message_seq, _)| *message_seq)
        .collect();
    if removable.is_empty() {
        return;
    }
    for message_seq in removable {
        stream.messages.remove(&message_seq);
    }
    if let Some((first_seq, first_message)) = stream.messages.iter().next() {
        stream.first_seq = *first_seq;
        stream.first_ts = Some(first_message.time.clone());
    } else {
        stream.first_seq = stream.last_seq.saturating_add(1);
        stream.first_ts = None;
    }
}

fn js_remove_interest_message_if_acked(state: &mut State, stream_name: &str, seq: u64) {
    let Some(stream) = state.js_streams.get_mut(stream_name) else {
        return;
    };
    match stream.config.get("retention").and_then(Value::as_str) {
        Some("workqueue") => {
            if stream.messages.remove(&seq).is_some() {
                if let Some((first_seq, first_message)) = stream.messages.iter().next() {
                    stream.first_seq = *first_seq;
                    stream.first_ts = Some(first_message.time.clone());
                } else {
                    stream.first_seq = stream.last_seq.saturating_add(1);
                    stream.first_ts = None;
                }
            }
            return;
        }
        Some("interest") => {}
        _ => return,
    }
    js_prune_interest_messages(stream);
}

fn js_recompute_ack_floor(consumer: &mut JsConsumer) {
    let mut min_consumer = None;
    let mut min_stream = None;
    for (pending_stream_seq, pending) in &consumer.pending {
        if pending.exhausted {
            continue;
        }
        min_consumer = Some(
            min_consumer.map_or(pending.first_consumer_seq, |first: u64| {
                first.min(pending.first_consumer_seq)
            }),
        );
        min_stream = Some(min_stream.map_or(*pending_stream_seq, |first: u64| {
            first.min(*pending_stream_seq)
        }));
    }
    consumer.ack_floor_consumer_seq = min_consumer
        .map(|first| first.saturating_sub(1))
        .unwrap_or(consumer.delivered_consumer_seq);
    consumer.ack_floor_stream_seq = min_stream
        .map(|first| first.saturating_sub(1))
        .unwrap_or(consumer.delivered_stream_seq);
}

/// Applies a JetStream ACK/TERM/WPI/NAK control frame.
///
/// Returns true only when an accepted ACK/TERM retired a delivered pending
/// record. Upstream `processAckMsgLocked` rejects a stream sequence at or above
/// the consumer's next delivery sequence before calling `mset.ackMsg`, so an
/// ACK/TERM for an undelivered message must not remove it from a WorkQueue.
fn js_ack_inner(state: &mut State, subject: &str, payload: &[u8]) -> bool {
    let Some((stream_name, consumer_name, stream_seq)) = js_ack_fields(subject) else {
        return false;
    };
    let Some(stream) = state.js_streams.get_mut(stream_name) else {
        return false;
    };
    let Some(consumer) = stream.consumers.get_mut(consumer_name) else {
        return false;
    };
    consumer.inactive_since = tokio::time::Instant::now();
    let is_push = consumer
        .config
        .get("deliver_subject")
        .and_then(Value::as_str)
        .is_some();
    let max_ack_pending = js_consumer_max_ack_pending(&consumer.config);
    let ack_needs_signal =
        is_push && max_ack_pending > 0 && consumer.pending.len() >= max_ack_pending as usize;
    if payload.starts_with(b"-NAK") {
        let mut redeliver_now = false;
        if let Some(pending) = consumer.pending.get_mut(&stream_seq) {
            let delay_argument = std::str::from_utf8(payload.get(4..).unwrap_or_default())
                .unwrap_or_default()
                .trim();
            let delay_nanos = if delay_argument.is_empty() {
                0
            } else if delay_argument.starts_with('{') {
                serde_json::from_str::<Value>(delay_argument)
                    .ok()
                    .and_then(|request| request.get("delay").and_then(Value::as_i64))
                    .unwrap_or(0)
                    .max(0) as u64
            } else {
                js_parse_go_duration(delay_argument).unwrap_or(0).max(0) as u64
            };
            pending.redeliver_at = Some(
                tokio::time::Instant::now()
                    .checked_add(Duration::from_nanos(delay_nanos))
                    .unwrap_or_else(tokio::time::Instant::now),
            );
            redeliver_now = delay_nanos == 0;
        }
        if redeliver_now && is_push {
            js_push_deliver(state, stream_name, consumer_name);
        }
        return false;
    }
    if payload == b"+WPI" {
        if let Some(pending) = consumer.pending.get_mut(&stream_seq) {
            if !pending.exhausted {
                pending.delivered_at = tokio::time::Instant::now();
                pending.redeliver_at = None;
            }
        }
        return false;
    }
    // Upstream processAck accepts an empty payload, "+ACK" or the deprecated
    // "+OK" as an ACK, and any "+TERM" prefix as TERM (the remaining bytes are
    // the optional termination reason). "+NXT" ACKs first and then requests
    // the next message(s) through the ACK publish's reply subject.
    let is_ack =
        payload.is_empty() || matches!(payload, b"+ACK" | b"+OK") || payload.starts_with(b"+NXT");
    let is_term = payload.starts_with(b"+TERM");
    if !is_ack && !is_term {
        return false;
    }
    if consumer
        .pending
        .get(&stream_seq)
        .is_some_and(|pending| pending.exhausted)
    {
        consumer.pending.remove(&stream_seq);
        consumer.ack_last_active = Some(js_now());
        if ack_needs_signal {
            js_push_deliver(state, stream_name, consumer_name);
        }
        return true;
    }
    let mut accepted_for_retention = false;
    if let Some(pending) = consumer.pending.remove(&stream_seq) {
        accepted_for_retention = true;
        if pending.store_pending {
            js_recompute_ack_floor(consumer);
        }
        consumer.ack_last_active = Some(js_now());
    }
    if ack_needs_signal {
        js_push_deliver(state, stream_name, consumer_name);
    }
    accepted_for_retention
}

fn handle_js_api(
    shared: &ServerShared,
    state: &mut State,
    subject: &str,
    payload: &[u8],
    reply: Option<&str>,
) -> Option<Vec<u8>> {
    let rest = subject.strip_prefix("$JS.API.")?;
    state.js_api_activity = true;
    let mut sdm_pushes: Vec<(String, String)> = Vec::new();
    for (name, stream) in state.js_streams.iter_mut() {
        for marker_subject in js_expire_stream(stream) {
            sdm_pushes.push((name.clone(), marker_subject));
        }
    }
    for (name, marker_subject) in sdm_pushes {
        js_push_new_messages(state, &name, &marker_subject);
    }
    if let Some(direct) = rest.strip_prefix("DIRECT.GET.") {
        let reply = reply.filter(|value| !value.is_empty())?;
        let (stream_name, subject_suffix) = match direct.split_once('.') {
            Some((stream_name, suffix)) => (stream_name, Some(suffix)),
            None => (direct, None),
        };
        let Some(stream) = state.js_streams.get(stream_name) else {
            state.publish_internal_reply(reply, None, Some(JS_DIRECT_GET_NO_RESPONDERS), b"");
            return None;
        };
        if stream.config.get("allow_direct").and_then(Value::as_bool) != Some(true) {
            state.publish_internal_reply(reply, None, Some(JS_DIRECT_GET_NO_RESPONDERS), b"");
            return None;
        }
        let request = match js_parse_direct_get_request(payload, subject_suffix) {
            Ok(request) => request,
            Err(status) => {
                state.publish_internal_reply(reply, None, Some(status), b"");
                return None;
            }
        };
        if !request.multi_last.is_empty() {
            let (messages, mut num_pending, up_to_seq) =
                match js_direct_get_multi_selection(stream, &request) {
                    Ok(selection) => selection,
                    Err(status) => {
                        state.publish_internal_reply(reply, None, Some(status), b"");
                        return None;
                    }
                };
            let max_bytes = if request.max_bytes == 0 {
                shared.config.max_pending
            } else {
                request.max_bytes
            };
            let mut sent_bytes = 0i64;
            let mut last_sequence = 0u64;
            let mut sent = 0usize;
            for message in messages {
                num_pending = num_pending.saturating_sub(1);
                let headers = js_direct_get_message_headers(
                    stream_name,
                    &message,
                    Some((num_pending, last_sequence)),
                );
                state.publish_internal_reply(reply, None, Some(&headers), &message.data);
                last_sequence = message.seq;
                sent_bytes = sent_bytes
                    .saturating_add(message.subject.len() as i64)
                    .saturating_add(message.headers.as_ref().map_or(0, Vec::len) as i64)
                    .saturating_add(message.data.len() as i64);
                if sent_bytes >= max_bytes {
                    break;
                }
                sent += 1;
                if request.batch > 0 && sent >= usize::try_from(request.batch).unwrap_or(usize::MAX)
                {
                    break;
                }
            }
            let eob = format!(
                "NATS/1.0 204 EOB\r\nNats-Num-Pending: {num_pending}\r\nNats-Last-Sequence: {last_sequence}\r\nNats-UpTo-Sequence: {up_to_seq}\r\n\r\n"
            );
            state.publish_internal_reply(reply, None, Some(eob.as_bytes()), b"");
            return None;
        }
        if request.batch != 0 && request.multi_last.is_empty() {
            let (messages, initial_pending) = js_direct_get_batch_selection(stream, &request);
            if request.batch > 0 && messages.is_empty() {
                state.publish_internal_reply(reply, None, Some(JS_DIRECT_GET_NOT_FOUND), b"");
                return None;
            }
            let mut num_pending = initial_pending;
            let mut last_sequence = 0u64;
            let max_bytes = if request.max_bytes == 0 {
                shared.config.max_pending
            } else {
                request.max_bytes
            };
            let mut sent_bytes = 0i64;
            for message in messages {
                if request.no_header {
                    state.publish_internal_reply(reply, None, None, &message.data);
                } else {
                    num_pending = num_pending.saturating_sub(1);
                    let headers = js_direct_get_message_headers(
                        stream_name,
                        &message,
                        Some((num_pending, last_sequence)),
                    );
                    state.publish_internal_reply(reply, None, Some(&headers), &message.data);
                }
                last_sequence = message.seq;
                sent_bytes = sent_bytes
                    .saturating_add(message.subject.len() as i64)
                    .saturating_add(message.headers.as_ref().map_or(0, Vec::len) as i64)
                    .saturating_add(message.data.len() as i64);
                if sent_bytes >= max_bytes {
                    break;
                }
            }
            let eob = format!(
                "NATS/1.0 204 EOB\r\nNats-Num-Pending: {num_pending}\r\nNats-Last-Sequence: {last_sequence}\r\n\r\n"
            );
            state.publish_internal_reply(reply, None, Some(eob.as_bytes()), b"");
            return None;
        }
        let start_seq = if request.batch == 0 && request.multi_last.is_empty() {
            request
                .start_time
                .as_deref()
                .map(|start| js_msg_get_start_sequence(stream, start))
        } else {
            None
        };
        let lookup = serde_json::json!({
            "seq": start_seq.unwrap_or(request.seq),
            "last_by_subj": request.last_by_subj,
            "next_by_subj": request.next_by_subj,
        });
        if let Some(message) = js_find_message(stream, &lookup).cloned() {
            if request.no_header {
                state.publish_internal_reply(reply, None, None, &message.data);
            } else {
                let headers = js_direct_get_message_headers(stream_name, &message, None);
                state.publish_internal_reply(reply, None, Some(&headers), &message.data);
            }
        } else {
            state.publish_internal_reply(reply, None, Some(JS_DIRECT_GET_NOT_FOUND), b"");
        }
        return None;
    }
    if let Some(consumer_rest) = rest.strip_prefix("CONSUMER.PAUSE.") {
        let pause_until =
            match js_parse_consumer_pause_request(payload, shared.config.jetstream_strict) {
                Ok(pause_until) => pause_until,
                Err((code, err_code, description)) => {
                    return Some(js_consumer_pause_error(code, err_code, &description));
                }
            };
        let Some((stream_name, consumer_name)) = consumer_rest.split_once('.') else {
            return Some(js_consumer_pause_error(
                400,
                10003,
                "consumer pause requires stream and consumer names",
            ));
        };
        let Some(consumer) = state
            .js_streams
            .get_mut(stream_name)
            .and_then(|stream| stream.consumers.get_mut(consumer_name))
        else {
            let (code, err_code, description) = if state.js_streams.contains_key(stream_name) {
                (404, 10014, "consumer not found")
            } else {
                (404, 10059, "stream not found")
            };
            return Some(js_consumer_pause_error(code, err_code, description));
        };
        let canonical = pause_until.and_then(js_time_utc_string);
        let zero = "0001-01-01T00:00:00Z";
        if let Some(config) = consumer.config.as_object_mut() {
            match canonical.as_deref() {
                Some(value) if value != zero => {
                    config.insert("pause_until".to_owned(), Value::String(value.to_owned()));
                }
                _ => {
                    config.remove("pause_until");
                }
            }
            js_set_consumer_static_metadata(config);
        }
        consumer.pause_woken = false;
        let now = time::OffsetDateTime::now_utc();
        let (paused, pause_remaining) = pause_until
            .map(|deadline| {
                if now < deadline {
                    (true, Some((deadline - now).whole_nanoseconds()))
                } else {
                    (false, None)
                }
            })
            .unwrap_or((false, None));
        let mut response = serde_json::json!({
            "type": "io.nats.jetstream.api.v1.consumer_pause_response",
            "paused": paused,
            "pause_until": canonical.unwrap_or_else(|| zero.to_owned()),
        });
        if let Some(remaining) = pause_remaining {
            response["pause_remaining"] = serde_json::json!(remaining);
        }
        return Some(response.to_string().into_bytes());
    }
    if let Some(unpin_rest) = rest.strip_prefix("CONSUMER.UNPIN.") {
        let (stream_name, consumer_name) = match unpin_rest.split_once('.') {
            Some((stream, consumer))
                if !stream.is_empty() && !consumer.is_empty() && !consumer.contains('.') =>
            {
                (stream, consumer)
            }
            _ => return None,
        };
        let group = match js_parse_consumer_unpin_request(payload) {
            Ok(group) => group,
            Err((code, err_code, description)) => {
                return Some(js_error(
                    "consumer_unpin_response",
                    code,
                    err_code,
                    &description,
                ));
            }
        };
        if group.is_empty() {
            return Some(js_error(
                "consumer_unpin_response",
                400,
                10025,
                "invalid JSON: consumer group not specified",
            ));
        }
        if !js_valid_priority_group_name(&group) {
            return Some(js_error(
                "consumer_unpin_response",
                400,
                10162,
                "Valid priority group name must match A-Z, a-z, 0-9, -_/=)+ and may not exceed 16 characters",
            ));
        }
        let Some(consumer) = state
            .js_streams
            .get(stream_name)
            .and_then(|stream| stream.consumers.get(consumer_name))
        else {
            let (code, err_code, description) = if state.js_streams.contains_key(stream_name) {
                (404, 10014, "consumer not found")
            } else {
                (404, 10059, "stream not found")
            };
            return Some(js_error(
                "consumer_unpin_response",
                code,
                err_code,
                description,
            ));
        };
        let configured = consumer
            .config
            .get("priority_groups")
            .and_then(Value::as_array)
            .is_some_and(|groups| {
                groups
                    .iter()
                    .any(|value| value.as_str() == Some(group.as_str()))
            });
        if !configured {
            return Some(js_error(
                "consumer_unpin_response",
                400,
                10160,
                "Provided priority group does not exist for this consumer",
            ));
        }
        // Upstream additionally clears the consumer's pin id, sends an
        // unpinned advisory and signals new messages. The candidate has no
        // pin state or advisory pipeline yet; this increment matches the
        // request validation and response shape.
        return Some(
            serde_json::json!({
                "type": "io.nats.jetstream.api.v1.consumer_unpin_response",
            })
            .to_string()
            .into_bytes(),
        );
    }
    if rest == "INFO" {
        let (memory, storage) = js_storage_bytes(&state.js_streams);
        let (reserved_memory, reserved_storage) = js_reserved_bytes(&state.js_streams);
        let mut response = serde_json::json!({
            "type": "io.nats.jetstream.api.v1.account_info_response",
            "memory": memory,
            "storage": storage,
            "reserved_memory": reserved_memory,
            "reserved_storage": reserved_storage,
            "streams": state.js_streams.len(),
            "consumers": state
                .js_streams
                .values()
                .map(|stream| stream.consumers.len())
                .sum::<usize>(),
            "limits": {
                "max_memory": -1,
                "max_storage": -1,
                "max_streams": -1,
                "max_consumers": -1,
                "max_ack_pending": -1,
                "memory_max_stream_bytes": -1,
                "storage_max_stream_bytes": -1,
                "max_bytes_required": false,
            },
            "api": {
                "level": 5,
                "total": state.js_api_total,
                "errors": state.js_api_errors,
            },
        });
        if !shared.config.jetstream_domain.is_empty() {
            response["domain"] = Value::String(shared.config.jetstream_domain.clone());
        }
        return Some(response.to_string().into_bytes());
    }
    if let Some(name) = rest.strip_prefix("STREAM.CREATE.") {
        let (mut config, subjects) = match js_parse_create(
            name,
            payload,
            shared.config.jetstream_strict,
            shared
                .config
                .jetstream_max_duplicate_window
                .as_nanos()
                .min(u128::from(u64::MAX)) as u64,
        ) {
            Ok(result) => result,
            Err(error) => return Some(error),
        };
        if state.js_streams.contains_key(name) {
            return Some(js_error(
                "stream_create_response",
                400,
                10058,
                "stream name already in use",
            ));
        }
        let overlaps_existing =
            js_stream_subjects_overlap_existing(&subjects, &state.js_streams, None);
        if overlaps_existing {
            return Some(js_error(
                "stream_create_response",
                400,
                10065,
                "subjects overlap with an existing stream",
            ));
        }
        let pedantic = serde_json::from_slice::<Value>(payload)
            .ok()
            .and_then(|request| request.get("pedantic").and_then(Value::as_bool))
            .unwrap_or(false);
        if let Err(error) = js_validate_stream_cross_stream(
            "stream_create_response",
            &mut config,
            &subjects,
            pedantic,
            &state.js_streams,
        ) {
            return Some(error);
        }
        if let Some(config_object) = config.as_object() {
            if let Err(error) = js_validate_stream_server_limits(
                "stream_create_response",
                config_object,
                &state.js_streams,
                None,
                shared,
            ) {
                return Some(error);
            }
        }
        let now = js_now();
        let initial_first_seq = config.get("first_seq").and_then(Value::as_u64).unwrap_or(0);
        let (first_seq, last_seq, next_seq) = if initial_first_seq > 0 {
            (
                initial_first_seq,
                initial_first_seq.saturating_sub(1),
                initial_first_seq,
            )
        } else {
            (0, 0, 1)
        };
        let mut stream = JsStream {
            subjects,
            config,
            created: now,
            messages: BTreeMap::new(),
            next_seq,
            first_seq,
            last_seq,
            first_ts: None,
            last_ts: None,
            mirror_last_active: None,
            mirror_activity_origin: None,
            source_seq: HashMap::new(),
            consumers: HashMap::new(),
            dedup: HashMap::new(),
            last_msg_id: String::new(),
            schedule_next: HashMap::new(),
        };
        let mirror_backfill = stream
            .config
            .get("mirror")
            .and_then(Value::as_object)
            .cloned();
        if let Some(mirror) = mirror_backfill {
            let external = mirror.get("external").is_some_and(Value::is_object);
            if !external {
                if let Some(origin_name) = mirror.get("name").and_then(Value::as_str) {
                    if let Some(origin) = state.js_streams.get(origin_name) {
                        js_mirror_backfill(&mut stream, origin, &mirror);
                        let now = tokio::time::Instant::now();
                        stream.mirror_last_active = Some(now);
                        stream.mirror_activity_origin = Some(now);
                    }
                }
            }
        }
        let source_backfill = stream
            .config
            .get("sources")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for source in &source_backfill {
            if source.get("external").is_some_and(Value::is_object)
                || source.get("consumer").is_some_and(Value::is_object)
            {
                continue;
            }
            let Some(origin_name) = source.get("name").and_then(Value::as_str) else {
                continue;
            };
            if let Some(origin) = state.js_streams.get(origin_name) {
                js_source_backfill(&mut stream, origin, source);
            }
        }
        let response = js_stream_info(shared, &stream, false);
        state.js_streams.insert(name.to_owned(), stream);
        return Some(response.to_string().into_bytes());
    }
    if let Some(name) = rest.strip_prefix("STREAM.INFO.") {
        let request = match js_parse_stream_info_request(payload, shared.config.jetstream_strict) {
            Ok(request) => request,
            Err((code, err_code, description)) => {
                return Some(js_stream_info_error(code, err_code, &description));
            }
        };
        return Some(match state.js_streams.get(name) {
            Some(stream) => js_stream_info_with_request(shared, stream, &request)
                .to_string()
                .into_bytes(),
            None => js_stream_info_error(404, 10059, "stream not found"),
        });
    }
    if let Some(name) = rest.strip_prefix("STREAM.DELETE.") {
        if !js_is_empty_request(payload) {
            return Some(js_error(
                "stream_delete_response",
                400,
                10038,
                "expected an empty request payload",
            ));
        }
        if state.js_streams.remove(name).is_none() {
            return Some(js_error(
                "stream_delete_response",
                404,
                10059,
                "stream not found",
            ));
        }
        return Some(
            serde_json::json!({
                "type": "io.nats.jetstream.api.v1.stream_delete_response",
                "success": true,
            })
            .to_string()
            .into_bytes(),
        );
    }
    if let Some(name) = rest.strip_prefix("STREAM.PURGE.") {
        let request = match js_parse_stream_purge_request(payload, shared.config.jetstream_strict) {
            Ok(request) => request,
            Err((code, err_code, description)) => {
                return Some(js_stream_purge_error(code, err_code, &description));
            }
        };
        let Some(stream) = state.js_streams.get_mut(name) else {
            return Some(js_stream_purge_error(404, 10059, "stream not found"));
        };
        if stream.config.get("sealed").and_then(Value::as_bool) == Some(true) {
            return Some(js_stream_purge_error(
                400,
                10109,
                "invalid operation on sealed stream",
            ));
        }
        if stream.config.get("deny_purge").and_then(Value::as_bool) == Some(true) {
            return Some(js_stream_purge_error(
                500,
                10110,
                "stream purge not permitted",
            ));
        }
        let (seq_limit, filter, keep) = match request {
            Some(request) => (request.seq, request.filter, request.keep),
            None => (None, None, None),
        };
        let full_purge = filter.is_none() && seq_limit.is_none() && keep.is_none();
        let mut eligible: Vec<u64> = stream
            .messages
            .values()
            .filter(|message| {
                filter
                    .as_deref()
                    .is_none_or(|pattern| subject_matches_filter(&message.subject, pattern))
            })
            .filter(|message| seq_limit.is_none_or(|limit| message.seq < limit))
            .map(|message| message.seq)
            .collect();
        if let Some(keep) = keep {
            let keep = keep as usize;
            if keep < eligible.len() {
                eligible.truncate(eligible.len() - keep);
            } else {
                eligible.clear();
            }
        }
        let purged = eligible.len();
        for seq in eligible {
            stream.messages.remove(&seq);
        }
        if filter.is_none() {
            if let Some(limit) = seq_limit.filter(|limit| *limit > 1 && *limit > stream.last_seq) {
                // Upstream empty-subject PurgeEx delegates nonzero sequence
                // purges to memStore.compact. When the requested sequence is
                // past the last message, compact removes everything and
                // advances FirstSeq/LastSeq so the next stored message gets
                // exactly `limit` rather than the old next sequence.
                stream.next_seq = limit;
                stream.last_seq = limit.saturating_sub(1);
            }
        }
        if stream.messages.is_empty() {
            stream.first_seq = stream.last_seq.saturating_add(1);
            stream.first_ts = None;
        } else {
            if let Some(first) = stream.messages.keys().next().copied() {
                stream.first_seq = first;
                stream.first_ts = stream
                    .messages
                    .get(&first)
                    .map(|message| message.time.clone());
            }
            stream.last_ts = stream
                .messages
                .values()
                .last()
                .map(|message| message.time.clone());
        }
        if full_purge {
            js_purge_all_consumers(stream, stream.first_seq);
        } else {
            js_purge_stream_consumers(stream, filter.as_deref().unwrap_or(""));
        }
        return Some(
            serde_json::json!({
                "type": "io.nats.jetstream.api.v1.stream_purge_response",
                "success": true,
                "purged": purged,
            })
            .to_string()
            .into_bytes(),
        );
    }
    if let Some(name) = rest.strip_prefix("STREAM.MSG.GET.") {
        let request = match js_parse_msg_get_request(payload, shared.config.jetstream_strict) {
            Ok(request) => request,
            Err((code, err_code, description)) => {
                return Some(js_error(
                    "stream_msg_get_response",
                    code,
                    err_code,
                    &description,
                ));
            }
        };
        if request.batch > 0 || request.max_bytes > 0 {
            return Some(js_error(
                "stream_msg_get_response",
                400,
                10003,
                "bad request",
            ));
        }
        let has_last = request
            .last_by_subj
            .as_deref()
            .is_some_and(|value| !value.is_empty());
        let has_next = request
            .next_by_subj
            .as_deref()
            .is_some_and(|value| !value.is_empty());
        let has_start = request.start_time.is_some();
        if (request.seq > 0 && has_last)
            || (request.seq == 0 && !has_last && !has_next && !has_start)
            || (request.seq > 0 && has_start)
            || (has_start && has_last)
            || (has_last && has_next)
        {
            return Some(js_error(
                "stream_msg_get_response",
                400,
                10003,
                "bad request",
            ));
        }
        let Some(stream) = state.js_streams.get(name) else {
            return Some(js_error(
                "stream_msg_get_response",
                404,
                10059,
                "stream not found",
            ));
        };
        let seq = request
            .start_time
            .as_deref()
            .map(|start| js_msg_get_start_sequence(stream, start))
            .unwrap_or(request.seq);
        let message = if seq > 0 && !has_next {
            stream.messages.get(&seq)
        } else if let Some(next) = request
            .next_by_subj
            .as_deref()
            .filter(|value| !value.is_empty())
        {
            stream.messages.values().find(|message| {
                message.seq >= seq && subject_matches_filter(&message.subject, next)
            })
        } else if let Some(last) = request
            .last_by_subj
            .as_deref()
            .filter(|value| !value.is_empty())
        {
            stream
                .messages
                .values()
                .rev()
                .find(|message| message.subject == last)
        } else {
            None
        };
        let Some(message) = message else {
            return Some(js_error(
                "stream_msg_get_response",
                404,
                10037,
                "no message found",
            ));
        };
        let mut body = serde_json::json!({
            "subject": message.subject,
            "seq": message.seq,
            "data": BASE64_STANDARD.encode(&message.data),
            "time": message.time,
        });
        if !request.no_header {
            if let Some(headers) = &message.headers {
                body["hdrs"] = Value::String(BASE64_STANDARD.encode(headers));
            }
        }
        return Some(
            serde_json::json!({
                "type": "io.nats.jetstream.api.v1.stream_msg_get_response",
                "message": body,
            })
            .to_string()
            .into_bytes(),
        );
    }
    if let Some(name) = rest.strip_prefix("STREAM.UPDATE.") {
        let kind = "stream_update_response";
        let request = match js_decode_stream_config_request_for_kind(
            kind,
            payload,
            shared.config.jetstream_strict,
        ) {
            Ok(value) => value,
            Err(error) => return Some(error),
        };
        let Value::Object(mut update) = request else {
            unreachable!("stream request decoding always yields an object");
        };
        if shared.config.jetstream_strict {
            if let Some(field) = js_stream_create_unknown_field(payload) {
                return Some(js_error(
                    kind,
                    400,
                    10025,
                    &format!("invalid JSON: json: unknown field \"{field}\""),
                ));
            }
        } else {
            update.retain(|key, _| js_stream_config_top_field_allowed(key));
        }
        let raw_request = serde_json::from_slice::<JsOrderedJsonObject>(payload).ok();
        if let Some(value) = update.get("name") {
            if !matches!(value, Value::Null | Value::String(_)) {
                let display = js_stream_config_field_display(raw_request.as_ref(), "name");
                return Some(js_error(
                    kind,
                    400,
                    10025,
                    &format!(
                        "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.{display} of type string",
                        js_json_go_kind(value)
                    ),
                ));
            }
        }
        if let Some(pedantic) = update.get("pedantic") {
            if !matches!(pedantic, Value::Null | Value::Bool(_)) {
                let display = js_stream_config_field_display(raw_request.as_ref(), "pedantic");
                return Some(js_error(
                    kind,
                    400,
                    10025,
                    &format!(
                        "invalid JSON: json: cannot unmarshal {} into Go struct field StreamConfigRequest.{display} of type bool",
                        js_json_go_kind(pedantic)
                    ),
                ));
            }
        }
        if let Err(error) =
            js_validate_stream_create_config_fields(kind, &mut update, raw_request.as_ref())
        {
            return Some(error);
        }
        let update_pedantic = update
            .get("pedantic")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let max_duplicate_window_ns = shared
            .config
            .jetstream_max_duplicate_window
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        let request_name = update
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if !js_is_valid_asset_name(&request_name) {
            return Some(js_error(
                kind,
                500,
                10052,
                "stream name is required and can not contain '.', '*', '>', '\\', '/'",
            ));
        }
        if request_name.len() > 255 {
            return Some(js_error(
                kind,
                500,
                10052,
                "stream name is too long, maximum allowed is 255",
            ));
        }
        if request_name != name {
            return Some(js_error(
                kind,
                400,
                10056,
                "stream name in subject does not match request",
            ));
        }
        let update_mirror_direct_expected = update
            .get("mirror")
            .and_then(Value::as_object)
            .and_then(|mirror| {
                if mirror.get("external").is_some_and(Value::is_object) {
                    return None;
                }
                let origin = mirror.get("name").and_then(Value::as_str)?;
                state.js_streams.get(origin).map(|origin| {
                    origin
                        .config
                        .get("allow_direct")
                        .and_then(Value::as_bool)
                        .unwrap_or(false)
                })
            });
        let Some(stream) = state.js_streams.get(name) else {
            return Some(js_error(kind, 404, 10059, "stream not found"));
        };
        let was_sealed = stream
            .config
            .get("sealed")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let update_sealed = update.get("sealed").and_then(Value::as_bool);
        let was_storage = stream
            .config
            .get("storage")
            .and_then(Value::as_str)
            .unwrap_or("file")
            .to_owned();
        let was_retention = stream
            .config
            .get("retention")
            .and_then(Value::as_str)
            .unwrap_or("limits")
            .to_owned();
        let was_deny_delete = stream
            .config
            .get("deny_delete")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let was_deny_purge = stream
            .config
            .get("deny_purge")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let update_deny_delete = update.get("deny_delete").and_then(Value::as_bool);
        let update_deny_purge = update.get("deny_purge").and_then(Value::as_bool);
        let was_allow_msg_ttl = stream
            .config
            .get("allow_msg_ttl")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let update_allow_msg_ttl = update.get("allow_msg_ttl").and_then(Value::as_bool);
        let was_allow_msg_counter = stream
            .config
            .get("allow_msg_counter")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let update_allow_msg_counter = update
            .get("allow_msg_counter")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let was_allow_msg_schedules = stream
            .config
            .get("allow_msg_schedules")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let update_allow_msg_schedules = update
            .get("allow_msg_schedules")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let was_persist_mode = stream
            .config
            .get("persist_mode")
            .and_then(Value::as_str)
            .unwrap_or("default")
            .to_owned();
        let update_persist_mode = update
            .get("persist_mode")
            .and_then(Value::as_str)
            .unwrap_or("default")
            .to_owned();
        let old_mirror = stream
            .config
            .get("mirror")
            .filter(|value| !value.is_null())
            .cloned();
        let update_has_mirror = update.contains_key("mirror");
        let update_has_mirror_direct = update
            .get("mirror_direct")
            .is_some_and(|value| !value.is_null());
        let update_has_subjects_key = update.contains_key("subjects");
        let update_has_sources_key = update.contains_key("sources");
        let update_has_max_consumers = update.contains_key("max_consumers");
        let update_has_max_msgs = update.contains_key("max_msgs");
        let update_has_max_bytes = update.contains_key("max_bytes");
        let update_has_max_age = update.contains_key("max_age");
        let update_has_max_msgs_per_subject = update.contains_key("max_msgs_per_subject");
        let update_has_max_msg_size = update.contains_key("max_msg_size");
        let update_has_duplicate_window = update.contains_key("duplicate_window");
        let update_has_storage = update.get("storage").is_some_and(|value| !value.is_null());
        let update_has_retention = update
            .get("retention")
            .is_some_and(|value| !value.is_null());
        let update_has_discard = update.get("discard").is_some_and(|value| !value.is_null());
        let update_has_num_replicas = update
            .get("num_replicas")
            .is_some_and(|value| !value.is_null());
        let update_has_compression = update
            .get("compression")
            .is_some_and(|value| !value.is_null());
        let update_has_allow_direct = update
            .get("allow_direct")
            .is_some_and(|value| !value.is_null());
        let update_has_allow_rollup_hdrs = update
            .get("allow_rollup_hdrs")
            .is_some_and(|value| !value.is_null());
        let update_has_consumer_limits = update
            .get("consumer_limits")
            .is_some_and(|value| !value.is_null());
        let update_has_sealed = update.get("sealed").is_some_and(|value| !value.is_null());
        let update_has_deny_delete = update
            .get("deny_delete")
            .is_some_and(|value| !value.is_null());
        let update_has_deny_purge = update
            .get("deny_purge")
            .is_some_and(|value| !value.is_null());
        let update_has_allow_msg_ttl = update
            .get("allow_msg_ttl")
            .is_some_and(|value| !value.is_null());
        let mut config = stream.config.as_object().cloned().unwrap_or_default();
        if !update_has_mirror {
            config.remove("mirror");
        }
        if !update_has_subjects_key {
            config.remove("subjects");
        }
        if !update_has_sources_key {
            config.remove("sources");
        }
        for field in [
            "description",
            "metadata",
            "subject_transform",
            "republish",
            "placement",
            "no_ack",
            "discard_new_per_subject",
            "allow_atomic",
            "allow_batched",
            "subject_delete_marker_ttl",
            "first_seq",
            "mirror_direct",
        ] {
            config.remove(field);
        }
        for (key, value) in update {
            if key != "name" && key != "pedantic" {
                config.insert(key, value);
            }
        }
        if config
            .get("description")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
        {
            config.remove("description");
        }
        for field in ["subject_transform", "republish", "placement"] {
            if config.get(field).is_none_or(Value::is_null) {
                config.remove(field);
            }
        }
        for field in [
            "no_ack",
            "discard_new_per_subject",
            "allow_atomic",
            "allow_batched",
        ] {
            if config.get(field).and_then(Value::as_bool) != Some(true) {
                config.remove(field);
            }
        }
        if config
            .get("first_seq")
            .is_some_and(|value| value.is_null() || value.as_u64() == Some(0))
        {
            config.remove("first_seq");
        }
        if config
            .get("subject_delete_marker_ttl")
            .is_none_or(Value::is_null)
            || config
                .get("subject_delete_marker_ttl")
                .and_then(Value::as_u64)
                == Some(0)
        {
            config.remove("subject_delete_marker_ttl");
        }
        if config.get("mirror").is_some_and(Value::is_null) {
            config.remove("mirror");
        }
        if config
            .get("subjects")
            .is_some_and(|value| value.is_null() || value.as_array().is_some_and(Vec::is_empty))
        {
            config.remove("subjects");
        }
        if config
            .get("sources")
            .is_some_and(|value| value.is_null() || value.as_array().is_some_and(Vec::is_empty))
        {
            config.remove("sources");
        }
        if !update_has_mirror_direct {
            config.insert("mirror_direct".to_owned(), serde_json::json!(false));
        }
        if let Some(expected) = update_mirror_direct_expected {
            let requested = config
                .get("mirror_direct")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if update_pedantic && requested != expected {
                return Some(js_error(
                    kind,
                    400,
                    10157,
                    "pedantic mode: origin stream has direct get set, mirror has it disabled",
                ));
            }
            config.insert("mirror_direct".to_owned(), serde_json::json!(expected));
        }
        js_normalize_stream_source_times(&mut config);
        let new_mirror = config.get("mirror").cloned();
        if new_mirror.is_some() && new_mirror != old_mirror {
            return Some(js_error(
                kind,
                400,
                10055,
                "stream mirror configuration can not be updated",
            ));
        }
        let has_sources = config
            .get("sources")
            .and_then(Value::as_array)
            .is_some_and(|sources| !sources.is_empty());
        let has_subjects = config
            .get("subjects")
            .and_then(Value::as_array)
            .is_some_and(|subjects| !subjects.is_empty());
        if !has_subjects {
            if config.get("mirror").is_none() && !has_sources {
                config.insert("subjects".into(), serde_json::json!([name]));
            } else {
                config.remove("subjects");
            }
        }
        for (field, present, default) in [
            (
                "max_consumers",
                update_has_max_consumers,
                serde_json::json!(-1),
            ),
            ("max_msgs", update_has_max_msgs, serde_json::json!(-1)),
            ("max_bytes", update_has_max_bytes, serde_json::json!(-1)),
            ("max_age", update_has_max_age, serde_json::json!(0)),
            (
                "max_msgs_per_subject",
                update_has_max_msgs_per_subject,
                serde_json::json!(-1),
            ),
            (
                "max_msg_size",
                update_has_max_msg_size,
                serde_json::json!(-1),
            ),
        ] {
            if !present {
                config.insert(field.to_owned(), default);
            }
        }
        for (field, present, default) in [
            ("storage", update_has_storage, serde_json::json!("file")),
            (
                "retention",
                update_has_retention,
                serde_json::json!("limits"),
            ),
            ("discard", update_has_discard, serde_json::json!("old")),
            (
                "num_replicas",
                update_has_num_replicas,
                serde_json::json!(1),
            ),
            (
                "compression",
                update_has_compression,
                serde_json::json!("none"),
            ),
            (
                "allow_direct",
                update_has_allow_direct,
                serde_json::json!(false),
            ),
            (
                "allow_rollup_hdrs",
                update_has_allow_rollup_hdrs,
                serde_json::json!(false),
            ),
            ("sealed", update_has_sealed, serde_json::json!(false)),
            (
                "deny_delete",
                update_has_deny_delete,
                serde_json::json!(false),
            ),
            (
                "deny_purge",
                update_has_deny_purge,
                serde_json::json!(false),
            ),
            (
                "allow_msg_ttl",
                update_has_allow_msg_ttl,
                serde_json::json!(false),
            ),
        ] {
            if !present {
                config.insert(field.to_owned(), default);
            }
        }
        if !update_has_consumer_limits {
            config.insert("consumer_limits".to_owned(), serde_json::json!({}));
        }
        if update_pedantic {
            for (field, label) in [
                ("max_msgs", "max_msgs"),
                ("max_msgs_per_subject", "max_msgs_per_subject"),
                ("max_bytes", "max_bytes"),
                ("max_msg_size", "max_msg_size"),
                ("max_consumers", "max_consumers"),
            ] {
                if config
                    .get(field)
                    .and_then(Value::as_i64)
                    .is_some_and(|limit| limit < -1)
                {
                    return Some(js_error(
                        kind,
                        400,
                        10157,
                        &format!("pedantic mode: {label} must be set to -1"),
                    ));
                }
            }
        }
        for field in [
            "max_consumers",
            "max_msgs",
            "max_bytes",
            "max_msgs_per_subject",
            "max_msg_size",
        ] {
            if config
                .get(field)
                .and_then(Value::as_i64)
                .is_some_and(|limit| limit == 0 || limit < -1)
            {
                config.insert(field.to_owned(), serde_json::json!(-1));
            }
        }
        if config
            .get("num_replicas")
            .and_then(Value::as_i64)
            .is_some_and(|replicas| replicas > 5)
        {
            return Some(js_error(kind, 500, 10052, "maximum replicas is 5"));
        }
        if config
            .get("num_replicas")
            .and_then(Value::as_i64)
            .is_some_and(|replicas| replicas < 0)
        {
            return Some(js_error(
                kind,
                400,
                10133,
                "replicas count cannot be negative",
            ));
        }
        if config
            .get("num_replicas")
            .and_then(Value::as_i64)
            .is_some_and(|replicas| replicas > 1)
        {
            return Some(js_error(
                kind,
                500,
                10074,
                "replicas > 1 not supported in non-clustered mode",
            ));
        }
        let update_subjects: Vec<String> = config
            .get("subjects")
            .and_then(Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        if let Err(error) =
            js_validate_stream_object_fields(kind, &mut config, &update_subjects, update_pedantic)
        {
            return Some(error);
        }
        if let Err(error) = js_validate_stream_source_semantics(kind, &config) {
            return Some(error);
        }
        let duplicate_window_is_zero = config
            .get("duplicate_window")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            == 0;
        if !update_has_duplicate_window || duplicate_window_is_zero {
            if config.get("mirror").is_none() && !has_sources {
                let max_age = config.get("max_age").and_then(Value::as_i64).unwrap_or(0);
                let mut max_window = 120_000_000_000u64;
                if max_duplicate_window_ns > 0 && max_window > max_duplicate_window_ns {
                    if update_pedantic {
                        return Some(js_error(
                            kind,
                            400,
                            10157,
                            "pedantic mode: duplicate window limits are higher than current limits",
                        ));
                    }
                    max_window = max_duplicate_window_ns;
                }
                let default = if max_age != 0 && (max_age as u64) < max_window {
                    if update_pedantic {
                        return Some(js_error(
                            kind,
                            400,
                            10157,
                            "pedantic mode: duplicate window cannot be bigger than max age",
                        ));
                    }
                    max_age as u64
                } else {
                    max_window
                };
                config.insert("duplicate_window".into(), serde_json::json!(default));
            } else {
                config.remove("duplicate_window");
            }
        }
        if config
            .get("storage")
            .and_then(Value::as_str)
            .unwrap_or("file")
            != was_storage
        {
            return Some(js_error(
                kind,
                500,
                10052,
                "stream configuration update can not change storage type",
            ));
        }
        let retention = config
            .get("retention")
            .and_then(Value::as_str)
            .unwrap_or("limits");
        let retention_changed_to_interest = was_retention != retention && retention == "interest";
        if retention != was_retention && (retention == "workqueue" || was_retention == "workqueue")
        {
            return Some(js_error(
                kind,
                500,
                10052,
                "stream configuration update can not change retention policy to/from workqueue",
            ));
        }
        if config
            .get("discard_new_per_subject")
            .and_then(Value::as_bool)
            == Some(true)
        {
            if config.get("discard").and_then(Value::as_str) != Some("new") {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "discard new per subject requires discard new policy to be set",
                ));
            }
            if config
                .get("max_msgs_per_subject")
                .and_then(Value::as_i64)
                .unwrap_or(-1)
                <= 0
            {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "discard new per subject requires max msgs per subject > 0",
                ));
            }
        }
        if update_persist_mode == "async" {
            if config.get("storage").and_then(Value::as_str) != Some("file") {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "async persist mode is only supported on file storage",
                ));
            }
            if config
                .get("num_replicas")
                .and_then(Value::as_u64)
                .is_some_and(|replicas| replicas > 1)
            {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "async persist mode is not supported on replicated streams",
                ));
            }
            if config.get("allow_atomic").and_then(Value::as_bool) == Some(true) {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "async persist mode is not supported with atomic batch publish",
                ));
            }
        }
        if was_sealed && update_sealed != Some(true) {
            return Some(js_error(
                kind,
                500,
                10052,
                "stream configuration update can not unseal a sealed stream",
            ));
        }
        if was_deny_delete && update_deny_delete != Some(true) {
            return Some(js_error(
                kind,
                500,
                10052,
                "stream configuration update can not cancel deny message deletes",
            ));
        }
        if was_deny_purge && update_deny_purge != Some(true) {
            return Some(js_error(
                kind,
                500,
                10052,
                "stream configuration update can not cancel deny purge",
            ));
        }
        let marker_sets_allow_ttl = config
            .get("subject_delete_marker_ttl")
            .and_then(Value::as_u64)
            .is_some_and(|ttl| ttl > 0);
        if was_allow_msg_ttl && update_allow_msg_ttl != Some(true) && !marker_sets_allow_ttl {
            return Some(js_error(
                kind,
                500,
                10052,
                "message TTL status can not be disabled",
            ));
        }
        if config.get("allow_msg_counter").and_then(Value::as_bool) == Some(true) {
            if config.get("discard").and_then(Value::as_str) == Some("new") {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "counter stream cannot use discard new",
                ));
            }
            if config.get("allow_msg_ttl").and_then(Value::as_bool) == Some(true) {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "counter stream cannot use message TTLs",
                ));
            }
            if config.get("allow_msg_schedules").and_then(Value::as_bool) == Some(true) {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "counter stream cannot use message schedules",
                ));
            }
            if config
                .get("retention")
                .and_then(Value::as_str)
                .unwrap_or("limits")
                != "limits"
            {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "counter stream can only use limits retention",
                ));
            }
        }
        if was_allow_msg_counter != update_allow_msg_counter {
            return Some(js_error(
                kind,
                500,
                10052,
                "stream configuration update can not change message counter setting",
            ));
        }
        if was_allow_msg_schedules && !update_allow_msg_schedules {
            return Some(js_error(
                kind,
                500,
                10052,
                "message schedules can not be disabled",
            ));
        }
        if update_allow_msg_schedules {
            if config.get("discard").and_then(Value::as_str) == Some("new") {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "message scheduling cannot use discard new",
                ));
            }
            if config.get("allow_rollup_hdrs").and_then(Value::as_bool) != Some(true) {
                if update_pedantic {
                    return Some(js_error(
                        kind,
                        500,
                        10052,
                        "message scheduling cannot be set if roll-ups are disabled",
                    ));
                }
                config.insert("allow_rollup_hdrs".to_owned(), serde_json::json!(true));
                config.insert("deny_purge".to_owned(), serde_json::json!(false));
            }
        }
        if let Some(ttl) = config
            .get("subject_delete_marker_ttl")
            .and_then(Value::as_u64)
            .filter(|ttl| *ttl > 0)
        {
            if ttl < 1_000_000_000 {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "subject delete marker TTL must be at least 1 second",
                ));
            }
            if config.get("allow_msg_ttl").and_then(Value::as_bool) != Some(true) {
                if update_pedantic {
                    return Some(js_error(
                        kind,
                        500,
                        10052,
                        "subject delete marker cannot be set if message TTLs are disabled",
                    ));
                }
                config.insert("allow_msg_ttl".to_owned(), serde_json::json!(true));
            }
            if config.get("allow_rollup_hdrs").and_then(Value::as_bool) != Some(true) {
                if update_pedantic {
                    return Some(js_error(
                        kind,
                        500,
                        10052,
                        "subject delete marker cannot be set if roll-ups are disabled",
                    ));
                }
                config.insert("allow_rollup_hdrs".to_owned(), serde_json::json!(true));
                config.insert("deny_purge".to_owned(), serde_json::json!(false));
            }
        } else if config
            .get("subject_delete_marker_ttl")
            .and_then(Value::as_i64)
            .is_some_and(|ttl| ttl < 0)
        {
            return Some(js_error(
                kind,
                500,
                10052,
                "subject delete marker TTL must not be negative",
            ));
        }
        if let Some(max_age) = config.get("max_age").and_then(Value::as_i64) {
            if max_age < 0 {
                return Some(js_error(kind, 500, 10052, "max age can not be negative"));
            }
            if max_age != 0 && max_age < 100_000_000 {
                return Some(js_error(kind, 500, 10052, "max age needs to be >= 100ms"));
            }
        }
        if let Some(window) = config.get("duplicate_window").and_then(Value::as_i64) {
            if window < 0 {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "duplicates window can not be negative",
                ));
            }
            let max_age = config.get("max_age").and_then(Value::as_i64).unwrap_or(0);
            if max_age != 0 && window > max_age {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "duplicates window can not be larger then max age",
                ));
            }
            if max_duplicate_window_ns > 0 && (window as u64) > max_duplicate_window_ns {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    &format!(
                        "duplicates window can not be larger then server limit of {}",
                        js_go_duration_string(max_duplicate_window_ns)
                    ),
                ));
            }
            if window > 0 && window < 100_000_000 {
                return Some(js_error(
                    kind,
                    500,
                    10052,
                    "duplicates window needs to be >= 100ms",
                ));
            }
        }
        if was_persist_mode != update_persist_mode {
            return Some(js_error(
                kind,
                500,
                10052,
                "stream configuration update can not change persist mode",
            ));
        }
        if config.get("deny_purge").and_then(Value::as_bool) == Some(true)
            && config.get("allow_rollup_hdrs").and_then(Value::as_bool) == Some(true)
        {
            return Some(js_error(
                kind,
                500,
                10052,
                "roll-ups require the purge permission",
            ));
        }
        if config.get("sealed").and_then(Value::as_bool) == Some(true) {
            config.insert("max_age".to_owned(), serde_json::json!(0));
            config.insert("discard".to_owned(), serde_json::json!("new"));
            config.insert("deny_delete".to_owned(), serde_json::json!(true));
            config.insert("deny_purge".to_owned(), serde_json::json!(true));
            config.insert("allow_rollup_hdrs".to_owned(), serde_json::json!(false));
        }
        let required_level = js_required_api_level(&config);
        let metadata = config
            .entry("metadata".to_owned())
            .or_insert_with(|| serde_json::json!({}));
        if !metadata.is_object() {
            *metadata = serde_json::json!({});
        }
        if let Some(metadata) = metadata.as_object_mut() {
            metadata.insert("_nats.level".into(), Value::String("5".into()));
            metadata.insert(
                "_nats.req.level".into(),
                Value::String(required_level.into()),
            );
            metadata.insert(
                "_nats.ver".into(),
                Value::String(TARGET_NATS_VERSION.to_owned()),
            );
        }
        let cross_stream_subjects: Vec<String> = config
            .get("subjects")
            .and_then(Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let mut cross_stream_config = Value::Object(config);
        if let Err(error) = js_validate_stream_cross_stream(
            kind,
            &mut cross_stream_config,
            &cross_stream_subjects,
            update_pedantic,
            &state.js_streams,
        ) {
            return Some(error);
        }
        let Value::Object(config) = cross_stream_config else {
            unreachable!("stream cross-stream validation preserves the config object");
        };
        if js_stream_subjects_overlap_existing(
            &cross_stream_subjects,
            &state.js_streams,
            Some(name),
        ) {
            return Some(js_error(
                kind,
                400,
                10065,
                "subjects overlap with an existing stream",
            ));
        }
        if let Err(error) =
            js_validate_stream_server_limits(kind, &config, &state.js_streams, Some(name), shared)
        {
            return Some(error);
        }
        let compact_interest_messages = retention_changed_to_interest
            && state
                .js_streams
                .get(name)
                .is_some_and(|stream| stream.consumers.is_empty() && !stream.messages.is_empty());
        let max_msg_size_changed = state
            .js_streams
            .get(name)
            .and_then(|stream| stream.config.get("max_msg_size"))
            .and_then(Value::as_i64)
            != config.get("max_msg_size").and_then(Value::as_i64);
        let new_rate_burst = js_consumer_rate_burst(
            config
                .get("max_msg_size")
                .and_then(Value::as_i64)
                .unwrap_or(-1),
            shared.config.max_payload,
        );
        let Some(stream) = state.js_streams.get_mut(name) else {
            unreachable!("stream remains present while update is validated");
        };
        if compact_interest_messages {
            stream.messages.clear();
            stream.first_seq = stream.last_seq.saturating_add(1);
            stream.first_ts = None;
        } else if retention_changed_to_interest {
            js_prune_interest_messages(stream);
        }
        if max_msg_size_changed {
            let now = tokio::time::Instant::now();
            for consumer in stream.consumers.values_mut() {
                let rate_limit = consumer
                    .config
                    .get("rate_limit_bps")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if rate_limit == 0 {
                    continue;
                }
                if consumer.rate_tokens.is_none() {
                    consumer.rate_tokens = Some(consumer.rate_burst);
                    consumer.rate_last_refill = now;
                }
                consumer.rate_burst = new_rate_burst;
            }
        }
        if let Some(subjects) = config.get("subjects").and_then(Value::as_array) {
            stream.subjects = subjects
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
        }
        stream.config = Value::Object(config);
        let mut response = js_stream_info(shared, stream, true);
        response["type"] = Value::String(format!("io.nats.jetstream.api.v1.{kind}"));
        if let Some(object) = response.as_object_mut() {
            for key in ["total", "offset", "limit", "cluster"] {
                object.remove(key);
            }
        }
        return Some(response.to_string().into_bytes());
    }
    if rest == "STREAM.LIST" || rest == "STREAM.NAMES" {
        let is_names = rest == "STREAM.NAMES";
        let request =
            match js_parse_stream_page_request(payload, shared.config.jetstream_strict, is_names) {
                Ok(request) => request,
                Err((code, err_code, description)) => {
                    return Some(js_stream_page_error(is_names, code, err_code, &description));
                }
            };
        let offset = request.offset.max(0) as usize;
        let filter = request.subject.as_deref().unwrap_or("");
        let mut names: Vec<String> = state.js_streams.keys().cloned().collect();
        names.sort();
        if !filter.is_empty() {
            names.retain(|name| {
                state.js_streams.get(name).is_some_and(|stream| {
                    stream
                        .subjects
                        .iter()
                        .any(|pattern| js_filters_overlap(filter, pattern))
                })
            });
        }
        let total = names.len();
        let offset = offset.min(total);
        if !is_names {
            let streams: Vec<Value> = names
                .into_iter()
                .skip(offset)
                .take(256)
                .filter_map(|name| state.js_streams.get(&name))
                .map(|stream| js_stream_list_item(shared, stream))
                .collect();
            return Some(
                serde_json::json!({
                    "type": "io.nats.jetstream.api.v1.stream_list_response",
                    "total": total,
                    "offset": offset,
                    "limit": 256,
                    "streams": streams,
                })
                .to_string()
                .into_bytes(),
            );
        }
        let streams: Vec<String> = names.into_iter().skip(offset).take(1024).collect();
        let streams = if streams.is_empty() {
            Value::Null
        } else {
            serde_json::json!(streams)
        };
        return Some(
            serde_json::json!({
                "type": "io.nats.jetstream.api.v1.stream_names_response",
                "total": total,
                "offset": offset,
                "limit": 1024,
                "streams": streams,
            })
            .to_string()
            .into_bytes(),
        );
    }
    if let Some(name) = rest.strip_prefix("STREAM.MSG.DELETE.") {
        let (seq, _no_erase) =
            match js_parse_msg_delete_request(payload, shared.config.jetstream_strict) {
                Ok(request) => request,
                Err((code, err_code, description)) => {
                    return Some(js_error(
                        "stream_msg_delete_response",
                        code,
                        err_code,
                        &description,
                    ));
                }
            };
        let Some(stream) = state.js_streams.get_mut(name) else {
            return Some(js_error(
                "stream_msg_delete_response",
                404,
                10059,
                "stream not found",
            ));
        };
        if stream.config.get("sealed").and_then(Value::as_bool) == Some(true) {
            return Some(js_error(
                "stream_msg_delete_response",
                400,
                10109,
                "invalid operation on sealed stream",
            ));
        }
        if stream.config.get("deny_delete").and_then(Value::as_bool) == Some(true) {
            return Some(js_error(
                "stream_msg_delete_response",
                500,
                10057,
                "message delete not permitted",
            ));
        }
        let first_removed = stream.first_seq == seq;
        if stream.messages.remove(&seq).is_none() {
            return Some(js_error(
                "stream_msg_delete_response",
                400,
                10043,
                &format!("sequence {seq} not found"),
            ));
        }
        if first_removed {
            if let Some((first_seq, first_message)) = stream.messages.iter().next() {
                stream.first_seq = *first_seq;
                stream.first_ts = Some(first_message.time.clone());
            } else {
                stream.first_seq = stream.last_seq.saturating_add(1);
                stream.first_ts = None;
            }
        }
        // Upstream stream delete calls decStreamPending, which terminates a
        // matching pending delivery like a scoped explicit ACK. A rate
        // reservation already selected by the delivery goroutine keeps its
        // local pmsg snapshot and still fires; only the stored pending record
        // is removed here.
        for consumer in stream.consumers.values_mut() {
            if let Some(pending) = consumer.pending.remove(&seq) {
                if pending.store_pending {
                    js_recompute_ack_floor(consumer);
                }
                consumer.ack_last_active = Some(js_now());
            }
        }
        return Some(
            serde_json::json!({
                "type": "io.nats.jetstream.api.v1.stream_msg_delete_response",
                "success": true,
            })
            .to_string()
            .into_bytes(),
        );
    }
    if rest.starts_with("CONSUMER.LIST.") || rest.starts_with("CONSUMER.NAMES.") {
        let is_list = rest.starts_with("CONSUMER.LIST.");
        let kind = if is_list {
            "consumer_list_response"
        } else {
            "consumer_names_response"
        };
        let request = match js_parse_consumer_page_request(payload, shared.config.jetstream_strict)
        {
            Ok(request) => request,
            Err((code, err_code, description)) => {
                return Some(js_consumer_page_error(
                    is_list,
                    code,
                    err_code,
                    &description,
                ));
            }
        };
        let stream_name = rest
            .strip_prefix("CONSUMER.LIST.")
            .or_else(|| rest.strip_prefix("CONSUMER.NAMES."))
            .unwrap_or("");
        let Some(stream) = state.js_streams.get(stream_name) else {
            return Some(js_consumer_page_error(
                is_list,
                404,
                10059,
                "stream not found",
            ));
        };
        let requested_offset = request.offset.max(0) as usize;
        let mut names: Vec<String> = stream.consumers.keys().cloned().collect();
        names.sort();
        let total = names.len();
        let offset = requested_offset.min(total);
        let limit = if is_list { 256 } else { 1024 };
        let names = names.into_iter().skip(offset).take(limit);
        let consumers: Vec<Value> = if is_list {
            names
                .filter_map(|name| {
                    stream
                        .consumers
                        .get(&name)
                        .map(|consumer| js_consumer_list_item(stream, stream_name, consumer))
                })
                .collect()
        } else {
            names.map(Value::String).collect()
        };
        return Some(
            serde_json::json!({
                "type": format!("io.nats.jetstream.api.v1.{kind}"),
                "total": total,
                "offset": offset,
                "limit": limit,
                "consumers": consumers,
            })
            .to_string()
            .into_bytes(),
        );
    }
    let consumer_create_rest =
        if let Some(consumer_rest) = rest.strip_prefix("CONSUMER.DURABLE.CREATE.") {
            Some((consumer_rest, true))
        } else {
            rest.strip_prefix("CONSUMER.CREATE.")
                .map(|consumer_rest| (consumer_rest, false))
        };
    if let Some((consumer_rest, is_durable_route)) = consumer_create_rest {
        let mut subject_has_name = false;
        let (stream_name, subject_name_owned, subject_filter) = if is_durable_route {
            let (stream, durable) = match consumer_rest.split_once('.') {
                Some((stream, durable)) if !durable.is_empty() && !durable.contains('.') => {
                    (stream, durable)
                }
                // Upstream registers $JS.API.CONSUMER.DURABLE.CREATE.*.* (exact
                // seven tokens), so malformed durable-create shapes reach no
                // handler and receive no response.
                _ => return None,
            };
            subject_has_name = true;
            (stream, durable.to_owned(), None)
        } else {
            match consumer_rest.split_once('.') {
                Some((stream, tail)) => {
                    let (name, filter) = match tail.split_once('.') {
                        Some((name, filter)) => (name, Some(filter)),
                        None => (tail, None),
                    };
                    subject_has_name = true;
                    (stream, name.to_owned(), filter)
                }
                None => {
                    let stream_name = consumer_rest;
                    let Some(stream) = state.js_streams.get(stream_name) else {
                        return Some(js_error(
                            "consumer_create_response",
                            404,
                            10059,
                            "stream not found",
                        ));
                    };
                    let candidate = loop {
                        let candidate = js_create_consumer_name();
                        if !stream.consumers.contains_key(&candidate) {
                            break candidate;
                        }
                    };
                    (stream_name, candidate, None)
                }
            }
        };
        if subject_name_owned.contains('/') || subject_name_owned.contains('\\') {
            return Some(js_error(
                "consumer_create_response",
                400,
                10127,
                "Consumer name can not contain path separators",
            ));
        }
        let legacy_ephemeral_route = !is_durable_route && !subject_has_name;
        if legacy_ephemeral_route {
            let payload_name = serde_json::from_slice::<Value>(payload)
                .ok()
                .and_then(|request| {
                    request
                        .get("config")
                        .and_then(|config| config.get("name"))
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .unwrap_or_default();
            if payload_name.contains('/') || payload_name.contains('\\') {
                return Some(js_error(
                    "consumer_create_response",
                    400,
                    10127,
                    "Consumer name can not contain path separators",
                ));
            }
        }
        let stream_consumer_limits = state
            .js_streams
            .get(stream_name)
            .and_then(|stream| stream.config.get("consumer_limits"))
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        let limits = JsConsumerLimitContext {
            server_max_ack_pending: shared.config.jetstream_max_ack_pending,
            server_max_request_batch: shared.config.jetstream_max_request_batch,
            stream_max_ack_pending: stream_consumer_limits
                .get("max_ack_pending")
                .and_then(Value::as_i64)
                .unwrap_or(0),
            stream_inactive_threshold: stream_consumer_limits
                .get("inactive_threshold")
                .and_then(Value::as_u64)
                .unwrap_or(0),
            stream_subjects: state
                .js_streams
                .get(stream_name)
                .map(|stream| stream.subjects.clone())
                .unwrap_or_default(),
            api_consumer_name: if subject_has_name {
                Some(subject_name_owned.clone())
            } else {
                None
            },
            api_subject_stream: Some(stream_name.to_owned()),
            strict: shared.config.jetstream_strict,
            api_durable_route: is_durable_route,
            api_legacy_ephemeral: legacy_ephemeral_route,
        };
        let (config, consumer_name) = match js_parse_consumer_config_with_limits(
            &subject_name_owned,
            subject_filter,
            payload,
            limits,
        ) {
            Ok(result) => result,
            Err(error) => return Some(error),
        };
        if config
            .get("num_replicas")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            > 1
        {
            return Some(js_error(
                "consumer_create_response",
                500,
                10074,
                "replicas > 1 not supported in non-clustered mode",
            ));
        }
        let action = serde_json::from_slice::<Value>(payload)
            .ok()
            .and_then(|request| {
                request
                    .get("action")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .unwrap_or_default();
        let update_action = action.is_empty() || action == "update";
        let updated_push_bound = if update_action {
            config
                .get("deliver_subject")
                .and_then(Value::as_str)
                .map(|subject| js_has_delivery_interest(state, subject))
        } else {
            None
        };
        let previous_deliver_subject = if update_action {
            state
                .js_streams
                .get(stream_name)
                .and_then(|stream| stream.consumers.get(&consumer_name))
                .and_then(|consumer| consumer.config.get("deliver_subject"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        } else {
            None
        };
        let previous_deliver_has_interest = previous_deliver_subject
            .as_deref()
            .is_some_and(|subject| js_has_delivery_interest(state, subject));
        let new_deliver_subject = config.get("deliver_subject").and_then(Value::as_str);
        if update_action
            && previous_deliver_subject.is_some()
            && new_deliver_subject.is_some()
            && previous_deliver_subject.as_deref() != new_deliver_subject
            && new_deliver_subject.is_some_and(js_reserved_deliver_subject)
        {
            return Some(js_error(
                "consumer_create_response",
                400,
                10112,
                "invalid push consumer deliver subject",
            ));
        }
        let mut wake_push_after_update = false;
        if update_action {
            let updated_response = {
                let Some(stream) = state.js_streams.get_mut(stream_name) else {
                    return Some(js_error(
                        "consumer_create_response",
                        404,
                        10059,
                        "stream not found",
                    ));
                };
                if stream.consumers.contains_key(&consumer_name)
                    && stream.config.get("retention").and_then(Value::as_str) == Some("workqueue")
                {
                    let new_filters = js_consumer_filter_subjects(&config);
                    if new_filters.is_empty() && stream.consumers.len() > 1 {
                        return Some(js_error(
                            "consumer_create_response",
                            400,
                            10099,
                            "multiple non-filtered consumers not allowed on workqueue stream",
                        ));
                    }
                    let overlaps_other = stream
                        .consumers
                        .iter()
                        .filter(|(name, _)| name.as_str() != consumer_name)
                        .any(|(_, existing)| {
                            existing.filter_subjects.is_empty()
                                || existing.filter_subjects.iter().any(|existing_filter| {
                                    new_filters.iter().any(|new_filter| {
                                        js_filters_overlap(existing_filter, new_filter)
                                    })
                                })
                        });
                    if overlaps_other {
                        return Some(js_error(
                            "consumer_create_response",
                            400,
                            10100,
                            "filtered consumer not unique on workqueue stream",
                        ));
                    }
                }
                if let Some(existing) = stream.consumers.get_mut(&consumer_name) {
                    let current_rate_burst = js_consumer_rate_burst(
                        stream
                            .config
                            .get("max_msg_size")
                            .and_then(Value::as_i64)
                            .unwrap_or(-1),
                        shared.config.max_payload,
                    );
                    let deliver_subject_changed =
                        existing.config.get("deliver_subject") != config.get("deliver_subject");
                    if deliver_subject_changed && previous_deliver_has_interest {
                        return Some(js_error(
                            "consumer_create_response",
                            400,
                            10013,
                            "consumer name already in use",
                        ));
                    }
                    wake_push_after_update = existing.config.get("max_ack_pending")
                        != config.get("max_ack_pending")
                        || deliver_subject_changed;
                    if let Err(error) =
                        js_apply_consumer_update(existing, &config, current_rate_burst)
                    {
                        return Some(error);
                    }
                    if let Some(bound) = updated_push_bound {
                        existing.push_bound = bound;
                    }
                    if deliver_subject_changed {
                        // Upstream updateDeliverSubjectLocked calls
                        // forceExpirePending: pending deliveries that have not
                        // reached max_deliver become immediately due on the new
                        // path, including an existing delayed-NAK schedule.
                        let now = tokio::time::Instant::now();
                        let max_deliver = existing
                            .config
                            .get("max_deliver")
                            .and_then(Value::as_i64)
                            .unwrap_or(-1);
                        for pending in existing.pending.values_mut() {
                            if pending.exhausted {
                                continue;
                            }
                            if max_deliver > 0 && pending.deliveries >= max_deliver as u64 {
                                pending.exhausted = true;
                                continue;
                            }
                            pending.redeliver_at = Some(now);
                        }
                    }
                }
                stream.consumers.get(&consumer_name).map(|existing| {
                    js_consumer_json(stream, stream_name, existing, "consumer_create_response")
                        .to_string()
                })
            };
            if updated_response.is_some() {
                let is_push = state
                    .js_streams
                    .get(stream_name)
                    .and_then(|stream| stream.consumers.get(&consumer_name))
                    .and_then(|consumer| consumer.config.get("deliver_subject"))
                    .is_some();
                if is_push && wake_push_after_update {
                    js_push_deliver(state, stream_name, &consumer_name);
                }
                let response = {
                    let Some(stream) = state.js_streams.get(stream_name) else {
                        return Some(js_error(
                            "consumer_create_response",
                            404,
                            10059,
                            "stream not found",
                        ));
                    };
                    stream.consumers.get(&consumer_name).map(|existing| {
                        js_consumer_json(stream, stream_name, existing, "consumer_create_response")
                            .to_string()
                    })
                };
                if let Some(response) = response {
                    return Some(response.into_bytes());
                }
            }
            if action == "update" {
                return Some(js_error(
                    "consumer_create_response",
                    400,
                    10149,
                    "consumer does not exist",
                ));
            }
        }
        // Upstream binds a new push consumer to existing interest in its
        // deliver subject. Subscriptions created before the consumer do not
        // emit a later subscribe event, so initialize push_bound here.
        let push_bound_at_creation = config
            .get("deliver_subject")
            .and_then(Value::as_str)
            .is_some_and(|subject| js_has_delivery_interest(state, subject));
        let Some(stream) = state.js_streams.get_mut(stream_name) else {
            return Some(js_error(
                "consumer_create_response",
                404,
                10059,
                "stream not found",
            ));
        };
        if let Some(existing) = stream.consumers.get(&consumer_name) {
            if action == "create" && existing.config != config {
                return Some(js_error(
                    "consumer_create_response",
                    400,
                    10148,
                    "consumer already exists",
                ));
            }
            return Some(
                js_consumer_json(stream, stream_name, existing, "consumer_create_response")
                    .to_string()
                    .into_bytes(),
            );
        }
        let stream_max_consumers = stream
            .config
            .get("max_consumers")
            .and_then(Value::as_i64)
            .unwrap_or(-1);
        let effective_max_consumers = if stream_max_consumers > 0 {
            stream_max_consumers
        } else if shared.config.jetstream_default_max_consumers > 0 {
            shared.config.jetstream_default_max_consumers
        } else {
            -1
        };
        if effective_max_consumers > 0 && stream.consumers.len() as i64 >= effective_max_consumers {
            return Some(js_error(
                "consumer_create_response",
                400,
                10026,
                "maximum consumers limit reached",
            ));
        }
        let config_is_push = config
            .get("deliver_subject")
            .and_then(Value::as_str)
            .is_some_and(|subject| !subject.is_empty());
        if config_is_push
            && config.get("ack_policy").and_then(Value::as_str) == Some("none")
            && config
                .get("max_ack_pending")
                .and_then(Value::as_i64)
                .unwrap_or(0)
                > 0
        {
            return Some(js_error(
                "consumer_create_response",
                400,
                10082,
                "consumer requires ack policy for max ack pending",
            ));
        }
        if stream.config.get("retention").and_then(Value::as_str) == Some("workqueue") {
            let ack_policy = config
                .get("ack_policy")
                .and_then(Value::as_str)
                .unwrap_or("explicit");
            if !config_is_push && ack_policy == "none" {
                return Some(js_error(
                    "consumer_create_response",
                    400,
                    10084,
                    "consumer in pull mode requires explicit ack policy on workqueue stream",
                ));
            }
            if ack_policy != "explicit" && ack_policy != "flow_control" {
                return Some(js_error(
                    "consumer_create_response",
                    400,
                    10098,
                    "workqueue stream requires explicit ack",
                ));
            }
            if config
                .get("deliver_policy")
                .and_then(Value::as_str)
                .unwrap_or("all")
                != "all"
            {
                return Some(js_error(
                    "consumer_create_response",
                    400,
                    10101,
                    "consumer must be deliver all on workqueue stream",
                ));
            }
            if !stream.consumers.is_empty() {
                let new_filters = js_consumer_filter_subjects(&config);
                if new_filters.is_empty() {
                    return Some(js_error(
                        "consumer_create_response",
                        400,
                        10099,
                        "multiple non-filtered consumers not allowed on workqueue stream",
                    ));
                }
                let overlaps_existing = stream.consumers.values().any(|existing| {
                    existing.filter_subjects.is_empty()
                        || existing.filter_subjects.iter().any(|existing_filter| {
                            new_filters
                                .iter()
                                .any(|new_filter| js_filters_overlap(existing_filter, new_filter))
                        })
                });
                if overlaps_existing {
                    return Some(js_error(
                        "consumer_create_response",
                        400,
                        10100,
                        "filtered consumer not unique on workqueue stream",
                    ));
                }
            }
        }
        if config
            .get("deliver_subject")
            .and_then(Value::as_str)
            .is_none()
            && config
                .get("rate_limit_bps")
                .and_then(Value::as_u64)
                .unwrap_or(0)
                > 0
        {
            return Some(js_error(
                "consumer_create_response",
                400,
                10086,
                "consumer in pull mode can not have rate limit set",
            ));
        }
        let filter_subjects = js_consumer_filter_subjects(&config);
        let JsStartingSelection {
            next_seq,
            delivered_stream_seq,
            ack_floor_stream_seq,
            skip_list,
            skip_resume,
        } = match js_select_starting_sequence(stream, &config, &filter_subjects) {
            Ok(selection) => selection,
            Err(error) => return Some(error),
        };
        let initial_rate_burst = js_consumer_rate_burst(
            stream
                .config
                .get("max_msg_size")
                .and_then(Value::as_i64)
                .unwrap_or(-1),
            shared.config.max_payload,
        );
        let pause_woken = !js_pause_deadline(&config)
            .is_some_and(|deadline| time::OffsetDateTime::now_utc() < deadline);
        let idle_heartbeat = js_consumer_idle_heartbeat(&config);
        let next_push_heartbeat = (config.get("deliver_subject").is_some()
            && !idle_heartbeat.is_zero())
        .then(|| tokio::time::Instant::now() + idle_heartbeat);
        let flow_control = config.get("flow_control").and_then(Value::as_bool) == Some(true);
        let flow_limit_bytes = if flow_control { 32 * 1024 * 1024 } else { 0 };
        let flow_window_bytes = if flow_control {
            flow_limit_bytes / 16
        } else {
            0
        };
        let consumer = JsConsumer {
            name: consumer_name.clone(),
            config,
            created: js_now(),
            push_bound: push_bound_at_creation,
            filter_subjects,
            next_seq,
            skip_list,
            skip_resume,
            delivered_stream_seq,
            delivered_consumer_seq: 0,
            last_active: None,
            ack_floor_stream_seq,
            ack_floor_consumer_seq: 0,
            ack_last_active: None,
            pending: BTreeMap::new(),
            waiting_count: 0,
            pause_woken,
            next_push_heartbeat,
            flow_control,
            flow_limit_bytes,
            flow_window_bytes,
            flow_pending_bytes: 0,
            flow_fc_bytes: 0,
            flow_fc_id: None,
            flow_eos_deadline: None,
            inactive_since: tokio::time::Instant::now(),
            rate_tokens: None,
            rate_last_refill: tokio::time::Instant::now(),
            rate_bps: 0,
            rate_wait_until: None,
            rate_reserved_kind: None,
            rate_reserved_seq: 0,
            rate_reserved_deliveries: 0,
            rate_reserved_message: None,
            rate_burst: initial_rate_burst,
        };
        let response = js_consumer_json(stream, stream_name, &consumer, "consumer_create_response");
        stream.consumers.insert(consumer_name.clone(), consumer);
        if push_bound_at_creation {
            js_push_deliver(state, stream_name, &consumer_name);
        }
        return Some(response.to_string().into_bytes());
    }
    if let Some(consumer_rest) = rest.strip_prefix("CONSUMER.RESET.") {
        let (stream_name, consumer_name) = consumer_rest.split_once('.')?;
        let exists = state
            .js_streams
            .get(stream_name)
            .is_some_and(|stream| stream.consumers.contains_key(consumer_name));
        if !exists {
            return None;
        }
        let requested = match js_parse_consumer_reset_request(payload) {
            Ok(seq) => seq,
            Err((code, err_code, description)) => {
                return Some(js_consumer_reset_error(code, err_code, &description));
            }
        };
        let reset_seq = {
            let stream = state.js_streams.get(stream_name)?;
            let consumer = stream.consumers.get(consumer_name)?;
            match js_consumer_reset_sequence(stream, consumer, requested) {
                Ok(seq) => seq,
                Err(reason) => {
                    return Some(js_consumer_reset_error(
                        400,
                        10204,
                        &format!("invalid reset: {reason}"),
                    ));
                }
            }
        };
        let (last_per_subject, reset_skip_list) = {
            let stream = state.js_streams.get(stream_name)?;
            let consumer = stream.consumers.get(consumer_name)?;
            let last_per_subject = consumer
                .config
                .get("deliver_policy")
                .and_then(Value::as_str)
                == Some("last_per_subject");
            let seqs = if last_per_subject {
                let mut latest_per_subject: BTreeMap<&str, u64> = BTreeMap::new();
                for message in stream.messages.values() {
                    if js_subject_matches_filters(&message.subject, &consumer.filter_subjects) {
                        latest_per_subject.insert(message.subject.as_str(), message.seq);
                    }
                }
                let mut seqs: Vec<u64> = latest_per_subject
                    .into_values()
                    .filter(|seq| *seq >= reset_seq)
                    .collect();
                seqs.sort_unstable();
                seqs
            } else {
                Vec::new()
            };
            (last_per_subject, seqs)
        };
        {
            let stream = state.js_streams.get_mut(stream_name)?;
            let consumer = stream.consumers.get_mut(consumer_name)?;
            consumer.pending.clear();
            consumer.next_seq = reset_seq;
            consumer.delivered_stream_seq = reset_seq.saturating_sub(1);
            consumer.delivered_consumer_seq = 0;
            consumer.ack_floor_stream_seq = reset_seq.saturating_sub(1);
            consumer.ack_floor_consumer_seq = 0;
            consumer.last_active = None;
            consumer.ack_last_active = None;
            consumer.skip_list.clear();
            consumer.skip_resume = 0;
            if last_per_subject {
                consumer.skip_resume = reset_skip_list.last().copied().unwrap_or(0);
                consumer.skip_list = reset_skip_list;
            }
        }
        let response = {
            let stream = state.js_streams.get(stream_name)?;
            let consumer = stream.consumers.get(consumer_name)?;
            let mut response =
                js_consumer_json(stream, stream_name, consumer, "consumer_reset_response");
            response["reset_seq"] = serde_json::json!(reset_seq);
            response
        };
        js_push_deliver(state, stream_name, consumer_name);
        js_service_pull_waiters_for_stream(state, stream_name);
        return Some(response.to_string().into_bytes());
    }
    if let Some(consumer_rest) = rest.strip_prefix("CONSUMER.INFO.") {
        if !js_is_empty_request(payload) {
            return Some(js_error(
                "consumer_info_response",
                400,
                10038,
                "expected an empty request payload",
            ));
        }
        let Some((stream_name, consumer_name)) = consumer_rest.split_once('.') else {
            return Some(js_error(
                "consumer_info_response",
                400,
                10003,
                "consumer info requires stream and consumer names",
            ));
        };
        let Some(stream) = state.js_streams.get(stream_name) else {
            return Some(js_error(
                "consumer_info_response",
                404,
                10059,
                "stream not found",
            ));
        };
        let Some(consumer) = stream.consumers.get(consumer_name) else {
            return Some(js_error(
                "consumer_info_response",
                404,
                10014,
                "consumer not found",
            ));
        };
        return Some(
            js_consumer_json(stream, stream_name, consumer, "consumer_info_response")
                .to_string()
                .into_bytes(),
        );
    }
    if let Some(consumer_rest) = rest.strip_prefix("CONSUMER.DELETE.") {
        if !js_is_empty_request(payload) {
            return Some(js_error(
                "consumer_delete_response",
                400,
                10038,
                "expected an empty request payload",
            ));
        }
        let Some((stream_name, consumer_name)) = consumer_rest.split_once('.') else {
            return Some(js_error(
                "consumer_delete_response",
                400,
                10003,
                "consumer delete requires stream and consumer names",
            ));
        };
        let Some(stream) = state.js_streams.get_mut(stream_name) else {
            return Some(js_error(
                "consumer_delete_response",
                404,
                10059,
                "stream not found",
            ));
        };
        if stream.consumers.remove(consumer_name).is_none() {
            return Some(js_error(
                "consumer_delete_response",
                404,
                10014,
                "consumer not found",
            ));
        }
        state
            .js_pull_waiters
            .remove(&(stream_name.to_owned(), consumer_name.to_owned()));
        return Some(
            serde_json::json!({
                "type": "io.nats.jetstream.api.v1.consumer_delete_response",
                "success": true,
            })
            .to_string()
            .into_bytes(),
        );
    }
    if let Some(consumer_rest) = rest.strip_prefix("CONSUMER.MSG.NEXT.") {
        let Some((stream_name, consumer_name)) = consumer_rest.split_once('.') else {
            return Some(js_error(
                "consumer_next_response",
                400,
                10003,
                "consumer next requires stream and consumer names",
            ));
        };
        if let Some(consumer) = state
            .js_streams
            .get_mut(stream_name)
            .and_then(|stream| stream.consumers.get_mut(consumer_name))
        {
            consumer.inactive_since = tokio::time::Instant::now();
        }
        let (response, _, _, _) =
            js_consumer_next(state, stream_name, consumer_name, reply, payload, true);
        return response;
    }
    Some(js_error(
        "error_response",
        404,
        10039,
        "unsupported JetStream API subject in this implementation",
    ))
}

fn js_filters_overlap(left: &str, right: &str) -> bool {
    let left: Vec<&str> = left.split('.').collect();
    let right: Vec<&str> = right.split('.').collect();
    fn overlap(left: &[&str], right: &[&str]) -> bool {
        match (left.first(), right.first()) {
            (None, None) => true,
            (Some(&">"), Some(_)) | (Some(_), Some(&">")) => !left.is_empty() && !right.is_empty(),
            (Some(&"*"), Some(_)) => overlap(&left[1..], &right[1..]),
            (Some(_), Some(&"*")) => overlap(&left[1..], &right[1..]),
            (Some(a), Some(b)) if a == b => overlap(&left[1..], &right[1..]),
            _ => false,
        }
    }
    overlap(&left, &right)
}

impl State {
    fn js_expire_for_subject(&mut self, subject: &str) {
        let name = self
            .js_streams
            .iter()
            .find(|(_, stream)| {
                stream
                    .subjects
                    .iter()
                    .any(|pattern| subject_matches_filter(subject, pattern))
            })
            .map(|(name, _)| name.clone());
        if let Some(name) = name {
            let mut sdm_pushes = Vec::new();
            if let Some(stream) = self.js_streams.get_mut(&name) {
                sdm_pushes = js_expire_stream(stream);
            }
            for marker_subject in sdm_pushes {
                js_push_new_messages(self, &name, &marker_subject);
            }
        }
    }

    fn js_last_subject_sequence(&self, subject: &str) -> Option<(String, u64)> {
        let name = self
            .js_streams
            .iter()
            .find(|(_, stream)| {
                stream
                    .subjects
                    .iter()
                    .any(|pattern| subject_matches_filter(subject, pattern))
            })
            .map(|(name, _)| name.clone())?;
        let stream = self.js_streams.get(&name)?;
        let last = stream
            .messages
            .values()
            .filter(|message| message.subject == subject)
            .map(|message| message.seq)
            .max()
            .unwrap_or(0);
        Some((name, last))
    }

    fn js_last_sequence_for_subject_in_stream(&self, stream_name: &str, subject: &str) -> u64 {
        self.js_streams
            .get(stream_name)
            .map(|stream| {
                stream
                    .messages
                    .values()
                    .filter(|message| message.subject == subject)
                    .map(|message| message.seq)
                    .max()
                    .unwrap_or(0)
            })
            .unwrap_or(0)
    }

    fn js_store_message(
        &mut self,
        subject: &str,
        headers: Option<&[u8]>,
        payload: &[u8],
    ) -> Option<JsStoreOutcome> {
        let name = self
            .js_streams
            .iter()
            .find(|(_, stream)| {
                stream
                    .subjects
                    .iter()
                    .any(|pattern| subject_matches_filter(subject, pattern))
            })
            .map(|(name, _)| name.clone())?;
        let stream = self.js_streams.get_mut(&name)?;
        let transformed = js_stream_input_subject(&stream.config, subject);
        let subject = transformed.as_deref().unwrap_or(subject);
        // Upstream assigns mset.tr from cfg.RePublish and checks the transform
        // against the stored subject after any input subject transform. An
        // invalid publish subject or a reserved destination suppresses the
        // republish only; the message is still stored.
        let republish_config = stream.config.get("republish");
        let republish_target = republish_config.and_then(|republish| {
            let source = republish.get("src").and_then(Value::as_str).unwrap_or("");
            let destination = republish.get("dest").and_then(Value::as_str).unwrap_or("");
            let target = js_transform_subject(source, destination, subject)?;
            (is_valid_subject(&target)
                && !contains_wildcard(&target)
                && !js_reserved_deliver_subject(&target))
            .then_some(target)
        });
        let republish_headers_only = republish_config
            .and_then(|republish| republish.get("headers_only"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        // Upstream calls store.LoadLastSeq(subject) before storing, so the
        // header reports the last still-existing sequence for this exact
        // subject (0 when none or when the previous message was removed).
        let republish_last_seq = if republish_target.is_some() {
            stream
                .messages
                .values()
                .filter(|message| message.subject == subject)
                .map(|message| message.seq)
                .max()
                .unwrap_or(0)
        } else {
            0
        };
        let max_per_subject = stream
            .config
            .get("max_msgs_per_subject")
            .and_then(Value::as_i64)
            .unwrap_or(-1);
        let allow_rollup = stream
            .config
            .get("allow_rollup_hdrs")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let has_interest = stream
            .consumers
            .values()
            .any(|consumer| js_subject_matches_filters(subject, &consumer.filter_subjects));
        if stream.config.get("retention").and_then(Value::as_str) == Some("interest")
            && !has_interest
        {
            // Upstream InterestPolicy publish without any consumer interest
            // skips message storage but still advances the stream sequence.
            let seq = stream.next_seq;
            stream.next_seq = stream.next_seq.saturating_add(1);
            stream.last_seq = seq;
            if stream.messages.is_empty() {
                stream.first_seq = seq.saturating_add(1);
                stream.first_ts = None;
            }
            let msg_id = js_header_value(headers, "Nats-Msg-Id");
            stream.last_msg_id = msg_id.unwrap_or_default().to_owned();
            if let Some(msg_id) = msg_id.filter(|id| !id.is_empty()) {
                // Upstream SkipMsgNoInterest still records the dedup entry for
                // a skipped message so retrying the same ID is recognized.
                stream
                    .dedup
                    .insert(msg_id.to_owned(), (seq, tokio::time::Instant::now()));
            }
            return Some(JsStoreOutcome {
                stream: name.clone(),
                seq,
                stored_subject: subject.to_owned(),
                republish: None,
            });
        }
        let mut rollup_sub_purge = false;
        if allow_rollup {
            let rollup = js_rollup_value(headers);
            if rollup.as_deref() == Some("sub") {
                // Upstream stores the new message first and then purges the
                // older messages of the subject with keep=1, which drives
                // consumer.purge for every matching consumer. Removal happens
                // before storage here to keep the existing limit/discard
                // decisions, and the consumer state is updated after the new
                // message is stored so start/first sequences match upstream.
                rollup_sub_purge = true;
                let rolled_up: Vec<u64> = stream
                    .messages
                    .iter()
                    .filter(|(_, message)| message.subject == subject)
                    .map(|(seq, _)| *seq)
                    .collect();
                for seq in rolled_up {
                    stream.messages.remove(&seq);
                }
            } else if rollup.as_deref() == Some("all") {
                // Upstream `processJetStreamMsgWithRollup` for rollup "all"
                // calls stream.purgeLocked(Keep:0, no subject) before storing
                // the new message, then runs consumer.purge on every consumer.
                let new_first_seq = stream.last_seq.saturating_add(1);
                stream.messages.clear();
                stream.first_seq = new_first_seq;
                stream.first_ts = None;
                js_purge_all_consumers(stream, new_first_seq);
            }
        }
        if max_per_subject > 0 {
            let limit = max_per_subject as usize;
            loop {
                let matching: Vec<u64> = stream
                    .messages
                    .values()
                    .filter(|message| message.subject == subject)
                    .map(|message| message.seq)
                    .collect();
                if matching.len() < limit {
                    break;
                }
                if let Some(oldest) = matching.first().copied() {
                    if let Some(removed) = stream.messages.remove(&oldest) {
                        js_terminate_pending_for_removed_message(stream, oldest, &removed.subject);
                    }
                } else {
                    break;
                }
            }
        }
        let seq = stream.next_seq;
        stream.next_seq = stream.next_seq.saturating_add(1);
        let time = js_now();
        let message = JsMessage {
            subject: subject.to_owned(),
            seq,
            data: payload.to_vec(),
            headers: headers.map(ToOwned::to_owned),
            time: time.clone(),
            published_at: tokio::time::Instant::now(),
        };
        stream.messages.insert(seq, message);
        stream.last_msg_id = js_header_value(headers, "Nats-Msg-Id")
            .unwrap_or_default()
            .to_owned();
        let max_msgs = stream
            .config
            .get("max_msgs")
            .and_then(Value::as_i64)
            .unwrap_or(-1);
        if max_msgs >= 0 {
            while stream.messages.len() as i64 > max_msgs {
                if let Some(oldest) = stream.messages.keys().next().copied() {
                    if let Some(removed) = stream.messages.remove(&oldest) {
                        js_terminate_pending_for_removed_message(stream, oldest, &removed.subject);
                    }
                } else {
                    break;
                }
            }
        }
        let max_bytes = stream
            .config
            .get("max_bytes")
            .and_then(Value::as_i64)
            .unwrap_or(-1);
        if max_bytes >= 0 {
            let storage = stream
                .config
                .get("storage")
                .and_then(Value::as_str)
                .unwrap_or("memory")
                .to_owned();
            let mut total_bytes: u64 = stream
                .messages
                .values()
                .map(|message| {
                    js_storage_record_size(
                        &storage,
                        &message.subject,
                        message.headers.as_deref(),
                        &message.data,
                    )
                })
                .sum();
            while total_bytes > max_bytes as u64 {
                let Some(oldest) = stream.messages.keys().next().copied() else {
                    break;
                };
                if let Some(removed) = stream.messages.remove(&oldest) {
                    js_terminate_pending_for_removed_message(stream, oldest, &removed.subject);
                    total_bytes = total_bytes.saturating_sub(js_storage_record_size(
                        &storage,
                        &removed.subject,
                        removed.headers.as_deref(),
                        &removed.data,
                    ));
                } else {
                    break;
                }
            }
        }
        stream.last_seq = seq;
        stream.last_ts = Some(time.clone());
        if let Some((first_seq, first_message)) = stream.messages.iter().next() {
            stream.first_seq = *first_seq;
            stream.first_ts = Some(first_message.time.clone());
        } else {
            stream.first_seq = stream.last_seq.saturating_add(1);
            stream.first_ts = None;
        }
        if stream.messages.contains_key(&seq) {
            if let Some(msg_id) = js_header_value(headers, "Nats-Msg-Id") {
                stream
                    .dedup
                    .insert(msg_id.to_owned(), (seq, tokio::time::Instant::now()));
            }
        }
        if rollup_sub_purge {
            js_purge_stream_consumers(stream, subject);
        }
        if js_header_value(headers, "Nats-Schedule-Next") == Some("purge") {
            if let Some(scheduler) =
                js_header_value(headers, "Nats-Scheduler").filter(|value| !value.is_empty())
            {
                let removed: Vec<u64> = stream
                    .messages
                    .values()
                    .filter(|message| message.subject == scheduler && message.seq != seq)
                    .map(|message| message.seq)
                    .collect();
                for removed_seq in removed {
                    stream.messages.remove(&removed_seq);
                }
                if let Some((first_seq, first_message)) = stream.messages.iter().next() {
                    stream.first_seq = *first_seq;
                    stream.first_ts = Some(first_message.time.clone());
                } else {
                    stream.first_seq = stream.last_seq.saturating_add(1);
                    stream.first_ts = None;
                }
                stream.last_ts = stream
                    .messages
                    .values()
                    .last()
                    .map(|message| message.time.clone());
                js_purge_stream_consumers(stream, scheduler);
            }
        }
        if stream.messages.contains_key(&seq) {
            let now = time::OffsetDateTime::now_utc();
            let mut schedule_parsed = false;
            if let Some(pattern) = js_header_value(headers, "Nats-Schedule") {
                let has_time_zone = js_header_exists(headers, "Nats-Schedule-Time-Zone");
                if let Ok(Some(parsed)) = js_parse_schedule_pattern(pattern, has_time_zone) {
                    if let Ok(message_time) = time::OffsetDateTime::parse(
                        &time,
                        &time::format_description::well_known::Rfc3339,
                    ) {
                        if let Some(next) = js_schedule_initial_next(parsed, message_time, now) {
                            stream
                                .schedule_next
                                .insert(subject.to_owned(), JsScheduleState::Active(next));
                            schedule_parsed = true;
                        }
                    }
                }
            }
            if !schedule_parsed {
                stream
                    .schedule_next
                    .insert(subject.to_owned(), JsScheduleState::Removed);
            }
            if let Some(schedule_next) = js_header_value(headers, "Nats-Schedule-Next") {
                if let Some(scheduler) =
                    js_header_value(headers, "Nats-Scheduler").filter(|value| !value.is_empty())
                {
                    if schedule_next == "purge" {
                        stream
                            .schedule_next
                            .insert(scheduler.to_owned(), JsScheduleState::Removed);
                    } else if let Ok(next) = time::OffsetDateTime::parse(
                        schedule_next,
                        &time::format_description::well_known::Rfc3339,
                    ) {
                        stream
                            .schedule_next
                            .insert(scheduler.to_owned(), JsScheduleState::Active(next));
                    }
                }
            }
        }
        let republish = republish_target.map(|target| {
            let republish_headers = js_republish_headers(
                headers,
                &name,
                subject,
                seq,
                &time,
                republish_last_seq,
                payload.len(),
                republish_headers_only,
            );
            JsRepublish {
                subject: target,
                headers: republish_headers,
                payload: if republish_headers_only {
                    Vec::new()
                } else {
                    payload.to_vec()
                },
            }
        });
        let outcome = JsStoreOutcome {
            stream: name,
            seq,
            stored_subject: subject.to_owned(),
            republish,
        };
        js_propagate_mirrors(
            self,
            &outcome.stream,
            &outcome.stored_subject,
            headers,
            payload,
            &time,
            seq,
        );
        js_propagate_sources(
            self,
            &outcome.stream,
            &outcome.stored_subject,
            headers,
            payload,
            seq,
        );
        Some(outcome)
    }
}

/// Build the republish header block exactly like upstream RePublish: the
/// original headers (when present) are kept and the Nats-* fields are appended
/// before the final blank line. headers_only adds Nats-Msg-Size and omits the
/// payload at the call site.
#[allow(clippy::too_many_arguments)]
fn js_republish_headers(
    existing: Option<&[u8]>,
    stream: &str,
    subject: &str,
    seq: u64,
    time: &str,
    last_seq: u64,
    msg_size: usize,
    headers_only: bool,
) -> Vec<u8> {
    let mut headers = Vec::with_capacity(existing.map_or(0, <[u8]>::len) + 128);
    match existing {
        Some(existing) => {
            // Upstream uses hdr[:len(hdr)-2:len(hdr)-2] to drop only the
            // terminating blank line and then appends the fields.
            let end = existing.len().saturating_sub(2);
            headers.extend_from_slice(&existing[..end]);
        }
        None => headers.extend_from_slice(b"NATS/1.0\r\n"),
    }
    headers.extend_from_slice(
        format!(
            "Nats-Stream: {stream}\r\nNats-Subject: {subject}\r\nNats-Sequence: {seq}\r\nNats-Time-Stamp: {time}\r\nNats-Last-Sequence: {last_seq}\r\n"
        )
        .as_bytes(),
    );
    if headers_only {
        headers.extend_from_slice(format!("Nats-Msg-Size: {msg_size}\r\n").as_bytes());
    }
    headers.extend_from_slice(b"\r\n");
    headers
}

/// Republish runs through the same inbound publish path as upstream's internal
/// JetStream client: core subscribers receive the message and other streams
/// may capture it. The internal sender uses an id that no real client can
/// have, so echo filtering never hides the republished message from the
/// original publisher's own subscriptions.
fn js_internal_publish_client(shared: &ServerShared) -> Arc<ClientShared> {
    let (tx, _rx) = mpsc::unbounded_channel();
    Arc::new(ClientShared::new(
        u64::MAX,
        SocketAddr::from(([0, 0, 0, 0], 0)),
        tx,
        None,
        false,
        0,
        shared.slow_consumers.clone(),
        shared.slow_consumer_clients.clone(),
        shared.stalled_clients.clone(),
    ))
}

fn js_header_value<'a>(headers: Option<&'a [u8]>, name: &str) -> Option<&'a str> {
    let hdr = headers?;
    let key = name.as_bytes();
    let mut index = header_key_index(hdr, key)? + key.len() + 1;
    while index < hdr.len() && hdr[index] == b' ' {
        index += 1;
    }
    let start = index;
    while index < hdr.len() {
        if hdr[index] == b'\r' && index + 1 < hdr.len() && hdr[index + 1] == b'\n' {
            break;
        }
        index += 1;
    }
    std::str::from_utf8(&hdr[start..index]).ok()
}

fn js_rollup_value(headers: Option<&[u8]>) -> Option<String> {
    js_header_value(headers, "Nats-Rollup")
        .filter(|value| !value.is_empty())
        .map(str::to_lowercase)
}

fn js_header_exists(headers: Option<&[u8]>, name: &str) -> bool {
    headers.is_some_and(|headers| header_key_index(headers, name.as_bytes()).is_some())
}

/// Upstream `removeHeaderIfPrefixPresent`: remove every header line whose key
/// starts with the given prefix and return nil when only the empty block is
/// left.
fn js_remove_headers_with_prefix(headers: Option<&[u8]>, prefix: &str) -> Option<Vec<u8>> {
    let mut filtered = headers?.to_vec();
    let prefix_bytes = prefix.as_bytes();
    loop {
        let Some(start) = (1..filtered.len()).find(|index| {
            filtered[index - 1] == b'\n' && filtered[*index..].starts_with(prefix_bytes)
        }) else {
            return Some(filtered);
        };
        let line_start = start + prefix_bytes.len();
        let Some(end) = filtered[line_start..]
            .windows(2)
            .position(|window| window == b"\r\n")
        else {
            return Some(filtered);
        };
        filtered.drain(start..line_start + end + 2);
        if filtered.len() <= b"NATS/1.0\r\n\r\n".len() {
            return None;
        }
    }
}

fn js_schedule_zone_supported(zone: &str) -> bool {
    // The candidate has no IANA time zone database; UTC is the only zone
    // supported for schedule headers (other zones are a documented boundary).
    zone == "UTC"
}

const JS_CRON_STAR_BIT: u64 = 1 << 63;
const JS_CRON_MONTH_NAMES: &[(&str, u64)] = &[
    ("jan", 1),
    ("feb", 2),
    ("mar", 3),
    ("apr", 4),
    ("may", 5),
    ("jun", 6),
    ("jul", 7),
    ("aug", 8),
    ("sep", 9),
    ("oct", 10),
    ("nov", 11),
    ("dec", 12),
];
const JS_CRON_DOW_NAMES: &[(&str, u64)] = &[
    ("sun", 0),
    ("mon", 1),
    ("tue", 2),
    ("wed", 3),
    ("thu", 4),
    ("fri", 5),
    ("sat", 6),
];

#[derive(Clone, Copy)]
struct JsCronSchedule {
    second: u64,
    minute: u64,
    hour: u64,
    day_of_month: u64,
    month: u64,
    day_of_week: u64,
}

impl JsCronSchedule {
    fn month_matches(&self, value: &time::OffsetDateTime) -> bool {
        (1u64 << u8::from(value.month())) & self.month != 0
    }

    fn day_matches(&self, value: &time::OffsetDateTime) -> bool {
        let day_of_month = (1u64 << value.day()) & self.day_of_month != 0;
        let day_of_week =
            (1u64 << value.weekday().number_days_from_sunday()) & self.day_of_week != 0;
        if self.day_of_month & JS_CRON_STAR_BIT != 0 || self.day_of_week & JS_CRON_STAR_BIT != 0 {
            day_of_month && day_of_week
        } else {
            day_of_month || day_of_week
        }
    }

    /// Mirrors upstream `parseCron`'s field increment loop from `base` (UTC).
    fn next_after(&self, base: time::OffsetDateTime) -> Option<time::OffsetDateTime> {
        let start_second = base.unix_timestamp().checked_add(1)?;
        let mut next = time::OffsetDateTime::from_unix_timestamp(start_second).ok()?;
        let year_limit = next.year().checked_add(5)?;
        let mut truncated = false;
        'wrap: loop {
            if next.year() > year_limit {
                return None;
            }
            while !self.month_matches(&next) {
                if !truncated {
                    truncated = true;
                    next = js_cron_timestamp(next.year(), u8::from(next.month()), 1, 0, 0, 0)?;
                }
                next = js_cron_add_one_month(next)?;
                if next.month() == time::Month::January {
                    continue 'wrap;
                }
            }
            while !self.day_matches(&next) {
                if !truncated {
                    truncated = true;
                    next = js_cron_timestamp(
                        next.year(),
                        u8::from(next.month()),
                        next.day(),
                        0,
                        0,
                        0,
                    )?;
                }
                next = next.checked_add(time::Duration::days(1))?;
                if next.day() == 1 {
                    continue 'wrap;
                }
            }
            while (1u64 << next.hour()) & self.hour == 0 {
                if !truncated {
                    truncated = true;
                    next = js_cron_timestamp(
                        next.year(),
                        u8::from(next.month()),
                        next.day(),
                        next.hour(),
                        0,
                        0,
                    )?;
                }
                next = next.checked_add(time::Duration::hours(1))?;
                if next.hour() == 0 {
                    continue 'wrap;
                }
            }
            while (1u64 << next.minute()) & self.minute == 0 {
                if !truncated {
                    truncated = true;
                    next = js_cron_timestamp(
                        next.year(),
                        u8::from(next.month()),
                        next.day(),
                        next.hour(),
                        next.minute(),
                        0,
                    )?;
                }
                next = next.checked_add(time::Duration::minutes(1))?;
                if next.minute() == 0 {
                    continue 'wrap;
                }
            }
            while (1u64 << next.second()) & self.second == 0 {
                if !truncated {
                    truncated = true;
                    next = js_cron_timestamp(
                        next.year(),
                        u8::from(next.month()),
                        next.day(),
                        next.hour(),
                        next.minute(),
                        next.second(),
                    )?;
                }
                next = next.checked_add(time::Duration::seconds(1))?;
                if next.second() == 0 {
                    continue 'wrap;
                }
            }
            return Some(next);
        }
    }
}

fn js_cron_parse(pattern: &str) -> Option<JsCronSchedule> {
    let fields: Vec<&str> = pattern.split_whitespace().collect();
    if fields.len() != 6 {
        return None;
    }
    Some(JsCronSchedule {
        second: js_cron_parse_field(fields[0], 0, 59, None)?,
        minute: js_cron_parse_field(fields[1], 0, 59, None)?,
        hour: js_cron_parse_field(fields[2], 0, 23, None)?,
        day_of_month: js_cron_parse_field(fields[3], 1, 31, None)?,
        month: js_cron_parse_field(fields[4], 1, 12, Some(JS_CRON_MONTH_NAMES))?,
        day_of_week: js_cron_parse_field(fields[5], 0, 6, Some(JS_CRON_DOW_NAMES))?,
    })
}

fn js_cron_parse_field(
    field: &str,
    min: u64,
    max: u64,
    names: Option<&[(&str, u64)]>,
) -> Option<u64> {
    let mut bits = 0u64;
    for expr in field.split(',').filter(|expr| !expr.is_empty()) {
        let mut slash_parts = expr.split('/');
        let range_part = slash_parts.next()?;
        let step_part = slash_parts.next();
        if slash_parts.next().is_some() {
            return None;
        }
        let mut hyphen_parts = range_part.split('-');
        let first = hyphen_parts.next()?;
        let second = hyphen_parts.next();
        let third = hyphen_parts.next();
        let single = second.is_none();
        let (start, mut end, mut extra);
        if first == "*" || first == "?" {
            start = min;
            end = max;
            extra = JS_CRON_STAR_BIT;
        } else {
            if third.is_some() {
                return None;
            }
            start = js_cron_parse_value(first, names)?;
            end = if single {
                start
            } else {
                js_cron_parse_value(second?, names)?
            };
            extra = 0;
        }
        let step = match step_part {
            Some(expr) => js_cron_parse_uint(expr)?,
            None => 1,
        };
        if step_part.is_some() && single {
            end = max;
        }
        if step > 1 {
            extra = 0;
        }
        if start < min || end > max || start > end || step == 0 {
            return None;
        }
        let mut value = start;
        while value <= end {
            bits |= 1u64 << value;
            match value.checked_add(step) {
                Some(next) => value = next,
                None => break,
            }
        }
        bits |= extra;
    }
    Some(bits)
}

fn js_cron_parse_value(expr: &str, names: Option<&[(&str, u64)]>) -> Option<u64> {
    if let Some(names) = names {
        for &(name, value) in names {
            if expr.eq_ignore_ascii_case(name) {
                return Some(value);
            }
        }
    }
    js_cron_parse_uint(expr)
}

fn js_cron_parse_uint(expr: &str) -> Option<u64> {
    let value: i64 = expr.parse().ok()?;
    if value < 0 {
        return None;
    }
    u64::try_from(value).ok()
}

fn js_cron_add_one_month(value: time::OffsetDateTime) -> Option<time::OffsetDateTime> {
    let year = value.year();
    let month = u8::from(value.month());
    let (next_year, next_month) = if month == 12 {
        (year.checked_add(1)?, 1)
    } else {
        (year, month + 1)
    };
    let days_in_next = js_cron_days_in_month(next_year, next_month);
    let (target_year, target_month, target_day) = if value.day() <= days_in_next {
        (next_year, next_month, value.day())
    } else {
        let (roll_year, roll_month) = if next_month == 12 {
            (next_year.checked_add(1)?, 1)
        } else {
            (next_year, next_month + 1)
        };
        (roll_year, roll_month, value.day() - days_in_next)
    };
    js_cron_timestamp(
        target_year,
        target_month,
        target_day,
        value.hour(),
        value.minute(),
        value.second(),
    )
}

fn js_cron_timestamp(
    year: i32,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
) -> Option<time::OffsetDateTime> {
    let month = match month {
        1 => time::Month::January,
        2 => time::Month::February,
        3 => time::Month::March,
        4 => time::Month::April,
        5 => time::Month::May,
        6 => time::Month::June,
        7 => time::Month::July,
        8 => time::Month::August,
        9 => time::Month::September,
        10 => time::Month::October,
        11 => time::Month::November,
        12 => time::Month::December,
        _ => return None,
    };
    let date = time::Date::from_calendar_date(year, month, day).ok()?;
    let clock = time::Time::from_hms(hour, minute, second).ok()?;
    Some(time::OffsetDateTime::new_utc(date, clock))
}

fn js_cron_days_in_month(year: i32, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

#[derive(Clone, Copy)]
enum JsSchedulePattern {
    At(time::OffsetDateTime),
    Every(i64),
    Cron(JsCronSchedule),
}

/// Parse the subset of upstream `parseMsgSchedule` implemented here: `@at`
/// with an RFC3339 timestamp, `@every` with a Go duration of at least one
/// second, and the six-field cron subset with predefined aliases. `@at` and
/// `@every` reject a time zone header; cron allows the UTC header already
/// validated by the caller. An empty pattern means no schedule.
fn js_parse_schedule_pattern(
    pattern: &str,
    has_time_zone: bool,
) -> Result<Option<JsSchedulePattern>, ()> {
    if pattern.is_empty() {
        return Ok(None);
    }
    if let Some(rest) = pattern.strip_prefix("@at ") {
        if has_time_zone {
            return Err(());
        }
        let at = time::OffsetDateTime::parse(rest, &time::format_description::well_known::Rfc3339)
            .map_err(|_| ())?;
        return Ok(Some(JsSchedulePattern::At(at)));
    }
    if let Some(rest) = pattern.strip_prefix("@every ") {
        if has_time_zone {
            return Err(());
        }
        let duration = js_parse_go_duration(rest).ok_or(())?;
        if duration < 1_000_000_000 {
            return Err(());
        }
        return Ok(Some(JsSchedulePattern::Every(duration)));
    }
    let cron_pattern = match pattern {
        "@yearly" | "@annually" => "0 0 0 1 1 *",
        "@monthly" => "0 0 0 1 * *",
        "@weekly" => "0 0 0 * * 0",
        "@daily" | "@midnight" => "0 0 0 * * *",
        "@hourly" => "0 0 * * * *",
        _ => pattern,
    };
    js_cron_parse(cron_pattern)
        .map(|cron| Some(JsSchedulePattern::Cron(cron)))
        .ok_or(())
}

/// Go's `time.Time.Round(time.Second)` for schedule timestamps.
fn js_schedule_round_second(value: time::OffsetDateTime) -> Option<time::OffsetDateTime> {
    let nanos = value.unix_timestamp_nanos();
    let seconds = nanos.checked_add(500_000_000)?.div_euclid(1_000_000_000);
    let seconds = i64::try_from(seconds).ok()?;
    time::OffsetDateTime::from_unix_timestamp(seconds).ok()
}

/// Compute the next deadline registered when a schedule message is stored,
/// matching upstream `nextMessageSchedule`'s skip-ahead for repeating modes.
fn js_schedule_initial_next(
    parsed: JsSchedulePattern,
    message_time: time::OffsetDateTime,
    now: time::OffsetDateTime,
) -> Option<time::OffsetDateTime> {
    match parsed {
        JsSchedulePattern::At(at) => Some(at),
        JsSchedulePattern::Every(interval_ns) => {
            let interval = time::Duration::nanoseconds(interval_ns);
            let next = js_schedule_round_second(message_time)?.checked_add(interval)?;
            if next < now {
                js_schedule_round_second(now)?.checked_add(interval)
            } else {
                Some(next)
            }
        }
        JsSchedulePattern::Cron(schedule) => {
            let next = schedule.next_after(message_time)?;
            if next < now {
                schedule.next_after(js_schedule_round_second(now)?)
            } else {
                Some(next)
            }
        }
    }
}

/// Mirrors the message scheduling half of upstream `checkMsgHeaders` for a
/// client publish: validates the schedule headers, auto-adds
/// `Nats-Rollup: sub` when a schedule is present and no rollup header exists,
/// and returns the updated headers (None keeps the originals).
fn js_validate_publish_schedule(
    state: &State,
    stream_name: &str,
    subject: &str,
    headers: Option<&[u8]>,
) -> Result<Option<Vec<u8>>, (i64, i64, String)> {
    let Some(stream) = state.js_streams.get(stream_name) else {
        return Ok(None);
    };
    let allow_schedules = stream
        .config
        .get("allow_msg_schedules")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let allow_ttl = stream
        .config
        .get("allow_msg_ttl")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let disabled = (400, 10188, "message schedules is disabled".to_owned());
    let mut has_schedule = false;
    if js_header_exists(headers, "Nats-Schedule") {
        let has_time_zone = js_header_exists(headers, "Nats-Schedule-Time-Zone");
        if has_time_zone {
            let zone = js_header_value(headers, "Nats-Schedule-Time-Zone").unwrap_or("");
            if zone.is_empty() || !js_schedule_zone_supported(zone) {
                return Err(if allow_schedules {
                    (
                        400,
                        10223,
                        "message schedules time zone is invalid".to_owned(),
                    )
                } else {
                    disabled
                });
            }
        }
        let pattern = js_header_value(headers, "Nats-Schedule").unwrap_or("");
        let parsed = js_parse_schedule_pattern(pattern, has_time_zone);
        let valid = match parsed {
            Ok(Some(JsSchedulePattern::Cron(schedule))) => schedule
                .next_after(time::OffsetDateTime::now_utc())
                .is_some(),
            Ok(_) => true,
            Err(()) => false,
        };
        if !valid {
            return Err(if allow_schedules {
                (
                    400,
                    10189,
                    "message schedules pattern is invalid".to_owned(),
                )
            } else {
                disabled
            });
        }
        if matches!(parsed, Ok(Some(_))) {
            if !allow_schedules {
                return Err(disabled);
            }
            has_schedule = true;
        }
    }
    let mut add_rollup = false;
    if has_schedule {
        let schedule_ttl = js_header_value(headers, "Nats-Schedule-TTL")
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        if let Some(ttl) = schedule_ttl.as_deref() {
            let probe = format!("NATS/1.0\r\nNats-TTL: {ttl}\r\n\r\n");
            if js_message_ttl(Some(probe.as_bytes())).is_err() {
                return Err((
                    400,
                    10191,
                    "message schedules invalid per-message TTL".to_owned(),
                ));
            }
        }
        if js_header_value(headers, "Nats-Schedule-Rollup")
            .is_some_and(|value| !value.is_empty() && value != "sub")
        {
            return Err((400, 10192, "message schedules invalid rollup".to_owned()));
        }
        if schedule_ttl.is_some() && !allow_ttl {
            return Err((400, 10166, "per-message TTL is disabled".to_owned()));
        }
        let target = js_header_value(headers, "Nats-Schedule-Target").unwrap_or("");
        if target.is_empty()
            || target == subject
            || !is_valid_subject(target)
            || contains_wildcard(target)
            || !stream
                .subjects
                .iter()
                .any(|pattern| js_subjects_collide(pattern, target))
        {
            return Err((400, 10190, "message schedules target is invalid".to_owned()));
        }
        let source = js_header_value(headers, "Nats-Schedule-Source").unwrap_or("");
        if !source.is_empty()
            && (source == target
                || source == subject
                || !is_valid_subject(source)
                || contains_wildcard(source)
                || !stream
                    .subjects
                    .iter()
                    .any(|pattern| js_subjects_collide(pattern, source)))
        {
            return Err((400, 10203, "message schedules source is invalid".to_owned()));
        }
        if js_rollup_value(headers).is_none() {
            add_rollup = true;
        } else if js_rollup_value(headers).as_deref() != Some("sub") {
            return Err((400, 10192, "message schedules invalid rollup".to_owned()));
        }
    }
    if js_header_value(headers, "Nats-Schedule-Next").is_some_and(|value| !value.is_empty()) {
        let next = js_header_value(headers, "Nats-Schedule-Next").unwrap_or("");
        if next != "purge" {
            return Err((400, 10212, "message schedules invalid scheduler".to_owned()));
        }
        let scheduler = js_header_value(headers, "Nats-Scheduler").unwrap_or("");
        if scheduler.is_empty()
            || scheduler == subject
            || !is_valid_subject(scheduler)
            || contains_wildcard(scheduler)
        {
            return Err((400, 10212, "message schedules invalid scheduler".to_owned()));
        }
        if !allow_schedules {
            return Err(disabled);
        }
        if let Some(last) = stream
            .messages
            .values()
            .rfind(|message| message.subject == scheduler)
        {
            if js_header_value(last.headers.as_deref(), "Nats-Schedule").is_none() {
                return Err((400, 10212, "message schedules invalid scheduler".to_owned()));
            }
        }
    } else if js_header_value(headers, "Nats-Scheduler").is_some_and(|value| !value.is_empty()) {
        return Err((400, 10212, "message schedules invalid scheduler".to_owned()));
    }
    if add_rollup {
        Ok(Some(js_set_header(headers, "Nats-Rollup", "sub")))
    } else {
        Ok(None)
    }
}

/// Fire due message schedules. Upstream schedules by subject (the last message
/// holds the schedule) and, when due, stores a target message with the schedule
/// headers stripped and Nats-Scheduler / Nats-Schedule-Next added. One-shot
/// schedules add Nats-Schedule-Next: purge and remove the schedule subject;
/// repeating `@every` schedules add the next RFC3339 timestamp and keep the
/// schedule message. The candidate scans stored messages each background tick,
/// derives the next repeating deadline from the latest schedule target (or the
/// schedule timestamp for the first fire), builds the same target message and
/// stores it through js_store_message.
struct JsDueSchedule {
    scheduler_subject: String,
    target: String,
    source: String,
    headers: Option<Vec<u8>>,
    payload: Vec<u8>,
    next_schedule: Option<String>,
}

fn js_schedule_repeat_result<F>(
    known_due: Option<time::OffsetDateTime>,
    schedule_time: time::OffsetDateTime,
    now: time::OffsetDateTime,
    next_after: F,
) -> Option<(time::OffsetDateTime, String)>
where
    F: Fn(time::OffsetDateTime) -> Option<time::OffsetDateTime>,
{
    let initial_due = next_after(schedule_time)?;
    let due = known_due.unwrap_or(initial_due);
    let next_after_due = next_after(due)?;
    let next = if next_after_due < now {
        let rounded_now = js_schedule_round_second(now)?;
        next_after(rounded_now)?
    } else {
        next_after_due
    };
    let next_text = next
        .format(&time::format_description::well_known::Rfc3339)
        .ok()?;
    Some((due, next_text))
}

fn js_fire_due_schedules(state: &mut State) -> bool {
    let mut fired = false;
    let stream_names: Vec<String> = state.js_streams.keys().cloned().collect();
    for stream_name in stream_names {
        let due_list: Vec<JsDueSchedule> = {
            let Some(stream) = state.js_streams.get(&stream_name) else {
                continue;
            };
            let now = time::OffsetDateTime::now_utc();
            let mut latest_repeat_next: HashMap<String, (u64, time::OffsetDateTime)> =
                HashMap::new();
            for message in stream.messages.values() {
                let Some(scheduler) = js_header_value(message.headers.as_deref(), "Nats-Scheduler")
                else {
                    continue;
                };
                let Some(next) = js_header_value(message.headers.as_deref(), "Nats-Schedule-Next")
                else {
                    continue;
                };
                if next == "purge" {
                    continue;
                }
                let Ok(next_time) = time::OffsetDateTime::parse(
                    next,
                    &time::format_description::well_known::Rfc3339,
                ) else {
                    continue;
                };
                latest_repeat_next.insert(scheduler.to_owned(), (message.seq, next_time));
            }
            let mut due_list = Vec::new();
            for message in stream.messages.values() {
                // Upstream `MsgScheduling.getScheduledMessages` only fires
                // when the last message on the subject is still the scheduled
                // sequence. Any later message (including a plain message or a
                // replacement schedule) owns the subject and cancels the old
                // schedule via `trackMsgSchedule`/`removeSubject`.
                if stream
                    .messages
                    .values()
                    .rfind(|other| other.subject == message.subject)
                    .is_some_and(|last| last.seq != message.seq)
                {
                    continue;
                }
                let Some(pattern) = js_header_value(message.headers.as_deref(), "Nats-Schedule")
                else {
                    continue;
                };
                let has_time_zone =
                    js_header_exists(message.headers.as_deref(), "Nats-Schedule-Time-Zone");
                let Ok(Some(parsed)) = js_parse_schedule_pattern(pattern, has_time_zone) else {
                    continue;
                };
                let known_due = match stream.schedule_next.get(&message.subject) {
                    Some(JsScheduleState::Active(next)) => Some(*next),
                    Some(JsScheduleState::Removed) => continue,
                    None => latest_repeat_next
                        .get(&message.subject)
                        .filter(|(target_seq, _)| *target_seq > message.seq)
                        .map(|(_, next)| *next),
                };
                let (due, next_schedule) = match parsed {
                    JsSchedulePattern::At(at) => (at, None),
                    JsSchedulePattern::Every(interval_ns) => {
                        let Ok(schedule_time) = time::OffsetDateTime::parse(
                            &message.time,
                            &time::format_description::well_known::Rfc3339,
                        ) else {
                            continue;
                        };
                        let interval = time::Duration::nanoseconds(interval_ns);
                        let Some((due, next_text)) =
                            js_schedule_repeat_result(known_due, schedule_time, now, |value| {
                                js_schedule_round_second(value)
                                    .and_then(|rounded| rounded.checked_add(interval))
                            })
                        else {
                            continue;
                        };
                        (due, Some(next_text))
                    }
                    JsSchedulePattern::Cron(schedule) => {
                        let Ok(schedule_time) = time::OffsetDateTime::parse(
                            &message.time,
                            &time::format_description::well_known::Rfc3339,
                        ) else {
                            continue;
                        };
                        let Some((due, next_text)) =
                            js_schedule_repeat_result(known_due, schedule_time, now, |value| {
                                schedule.next_after(value)
                            })
                        else {
                            continue;
                        };
                        (due, Some(next_text))
                    }
                };
                if due > now {
                    continue;
                }
                let target = js_header_value(message.headers.as_deref(), "Nats-Schedule-Target")
                    .unwrap_or("");
                if target.is_empty() {
                    continue;
                }
                let source = js_header_value(message.headers.as_deref(), "Nats-Schedule-Source")
                    .unwrap_or("");
                due_list.push(JsDueSchedule {
                    scheduler_subject: message.subject.clone(),
                    target: target.to_owned(),
                    source: source.to_owned(),
                    headers: message.headers.clone(),
                    payload: message.data.clone(),
                    next_schedule,
                });
            }
            due_list
        };
        for schedule in due_list {
            let JsDueSchedule {
                scheduler_subject,
                target,
                source,
                headers,
                payload,
                next_schedule,
            } = schedule;
            let Some(schedule_headers) = headers.as_deref() else {
                continue;
            };
            let ttl = js_header_value(Some(schedule_headers), "Nats-Schedule-TTL")
                .filter(|value| !value.is_empty())
                .map(str::to_owned);
            let rollup = js_header_value(Some(schedule_headers), "Nats-Schedule-Rollup")
                .filter(|value| !value.is_empty())
                .map(str::to_owned);
            // Upstream captures target, TTL, rollup and source from the
            // schedule message, then replaces only the message content with
            // the last message on the source subject when one exists. Without
            // a source message the schedule message's own content is used.
            let source_content = if source.is_empty() {
                None
            } else {
                state
                    .js_streams
                    .get(&stream_name)
                    .and_then(|stream| {
                        stream
                            .messages
                            .values()
                            .rfind(|message| message.subject == source)
                    })
                    .map(|message| (message.headers.clone(), message.data.clone()))
            };
            let (content_headers, content_payload) = match source_content {
                Some((headers, data)) => (headers, data),
                None => (headers.clone(), payload),
            };
            let stripped =
                js_remove_headers_with_prefix(content_headers.as_deref(), "Nats-Schedule");
            let stripped = js_remove_headers_with_prefix(stripped.as_deref(), "Nats-Expected-");
            let stripped = js_remove_header(stripped.as_deref(), "Nats-Msg-Id");
            let stripped = js_remove_header(stripped.as_deref(), "Nats-TTL");
            let stripped = js_remove_header(stripped.as_deref(), "Nats-Rollup");
            let mut target_headers =
                js_set_header(stripped.as_deref(), "Nats-Scheduler", &scheduler_subject);
            target_headers = js_set_header(
                Some(&target_headers),
                "Nats-Schedule-Next",
                next_schedule.as_deref().unwrap_or("purge"),
            );
            if let Some(ttl) = ttl {
                target_headers = js_set_header(Some(&target_headers), "Nats-TTL", &ttl);
            }
            if let Some(rollup) = rollup {
                target_headers = js_set_header(Some(&target_headers), "Nats-Rollup", &rollup);
            }
            if let Some(stored) =
                state.js_store_message(&target, Some(&target_headers), &content_payload)
            {
                fired = true;
                js_push_new_messages(state, &stored.stream, &stored.stored_subject);
            }
        }
    }
    fired
}

/// Signed arbitrary-precision decimal used by JetStream message counters.
/// Upstream uses `math/big.Int` and stores the canonical decimal string.
#[derive(Clone)]
struct JsCounterNumber {
    negative: bool,
    digits: String,
}

impl JsCounterNumber {
    fn zero() -> Self {
        Self {
            negative: false,
            digits: "0".to_owned(),
        }
    }

    /// Mirrors `big.Int.SetString(value, 10)`: optional sign, ASCII decimal
    /// digits, no whitespace or separators. Leading zeros are normalized.
    fn parse(text: &str) -> Option<Self> {
        let (negative, digits) = match text.as_bytes().first() {
            Some(b'+') => (false, &text[1..]),
            Some(b'-') => (true, &text[1..]),
            _ => (false, text),
        };
        if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let digits = digits.trim_start_matches('0');
        if digits.is_empty() {
            return Some(Self::zero());
        }
        Some(Self {
            negative,
            digits: digits.to_owned(),
        })
    }

    fn text(&self) -> String {
        if self.negative {
            format!("-{}", self.digits)
        } else {
            self.digits.clone()
        }
    }

    fn add(&self, other: &Self) -> Self {
        if self.negative == other.negative {
            let digits = js_decimal_add(&self.digits, &other.digits);
            let negative = self.negative && digits != "0";
            return Self { negative, digits };
        }
        match js_decimal_compare(&self.digits, &other.digits) {
            std::cmp::Ordering::Equal => Self::zero(),
            std::cmp::Ordering::Greater => {
                let digits = js_decimal_subtract(&self.digits, &other.digits);
                Self {
                    negative: self.negative && digits != "0",
                    digits,
                }
            }
            std::cmp::Ordering::Less => {
                let digits = js_decimal_subtract(&other.digits, &self.digits);
                Self {
                    negative: other.negative && digits != "0",
                    digits,
                }
            }
        }
    }
}

fn js_decimal_compare(left: &str, right: &str) -> std::cmp::Ordering {
    left.len().cmp(&right.len()).then_with(|| left.cmp(right))
}

fn js_decimal_add(left: &str, right: &str) -> String {
    let left = left.as_bytes();
    let right = right.as_bytes();
    let (mut i, mut j) = (left.len(), right.len());
    let (mut carry, mut output) = (0u8, Vec::with_capacity(left.len().max(right.len()) + 1));
    while i > 0 || j > 0 || carry > 0 {
        let mut sum = carry;
        if i > 0 {
            i -= 1;
            sum += left[i] - b'0';
        }
        if j > 0 {
            j -= 1;
            sum += right[j] - b'0';
        }
        output.push(b'0' + sum % 10);
        carry = sum / 10;
    }
    output.reverse();
    String::from_utf8(output).expect("decimal addition emits ASCII digits")
}

fn js_decimal_subtract(left: &str, right: &str) -> String {
    let left = left.as_bytes();
    let right = right.as_bytes();
    let (mut i, mut j) = (left.len(), right.len());
    let mut borrow = 0i16;
    let mut output = Vec::with_capacity(left.len());
    while i > 0 {
        i -= 1;
        let subtrahend = if j > 0 {
            j -= 1;
            right[j] - b'0'
        } else {
            0
        };
        let mut digit = i16::from(left[i] - b'0') - i16::from(subtrahend) - borrow;
        if digit < 0 {
            digit += 10;
            borrow = 1;
        } else {
            borrow = 0;
        }
        output.push(b'0' + digit as u8);
    }
    while output.len() > 1 && output.last() == Some(&b'0') {
        output.pop();
    }
    output.reverse();
    String::from_utf8(output).expect("decimal subtraction emits ASCII digits")
}

/// Upstream unmarshals the previous counter payload into `CounterValue`.
/// JSON `null`, a missing field, an empty value, or a non-decimal value leave
/// the starting total at zero; other malformed shapes return counter broken.
fn js_counter_total_from_payload(payload: &[u8]) -> Result<JsCounterNumber, ()> {
    let value: Value = serde_json::from_slice(payload).map_err(|_| ())?;
    let previous = match value {
        Value::Null => String::new(),
        Value::Object(object) => match object.get("val") {
            None | Some(Value::Null) => String::new(),
            Some(Value::String(text)) => text.clone(),
            Some(_) => return Err(()),
        },
        _ => return Err(()),
    };
    Ok(JsCounterNumber::parse(&previous).unwrap_or_else(JsCounterNumber::zero))
}

fn js_counter_next_total(
    stream: &JsStream,
    subject: &str,
    increment: &JsCounterNumber,
) -> Result<String, ()> {
    let previous = match stream
        .messages
        .values()
        .filter(|message| message.subject == subject)
        .max_by_key(|message| message.seq)
    {
        Some(message) => js_counter_total_from_payload(&message.data)?,
        None => JsCounterNumber::zero(),
    };
    Ok(previous.add(increment).text())
}

fn js_counter_headers_incompatible(headers: Option<&[u8]>) -> bool {
    const INCOMPATIBLE: [&str; 6] = [
        "Nats-Rollup",
        "Nats-Expected-Stream",
        "Nats-Expected-Last-Msg-Id",
        "Nats-Expected-Last-Subject-Sequence",
        "Nats-Expected-Last-Subject-Sequence-Subject",
        "Nats-Expected-Last-Sequence",
    ];
    INCOMPATIBLE
        .iter()
        .any(|name| js_header_value(headers, name).is_some_and(|value| !value.is_empty()))
}

fn js_send_publish_error(
    state: &mut State,
    reply: Option<&str>,
    stream_name: &str,
    code: i64,
    err_code: i64,
    description: &str,
) {
    // Upstream `canRespond := !mset.cfg.NoAck && len(reply) > 0`: a no-ack
    // stream suppresses every publish response, including errors.
    if state
        .js_streams
        .get(stream_name)
        .and_then(|stream| stream.config.get("no_ack"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        return;
    }
    if let Some(reply) = reply.filter(|value| !value.is_empty()) {
        let ack = serde_json::json!({
            "error": {
                "code": code,
                "err_code": err_code,
                "description": description,
            },
            "stream": stream_name,
            "seq": 0,
        })
        .to_string();
        state.publish_internal(reply, None, ack.as_bytes());
    }
}

/// Parses the `JSApiMsgDeleteRequest` subset used by STREAM.MSG.DELETE:
/// empty or `{}` requests are bad requests; syntactically valid requests
/// default missing `seq` to zero (upstream then reports sequence 0 not found);
/// invalid JSON and field type errors use the upstream 10025 description.
fn js_parse_msg_delete_request(
    payload: &[u8],
    strict: bool,
) -> Result<(u64, bool), (i64, i64, String)> {
    if payload.is_empty() || payload == b"{}" {
        return Err((400, 10003, "bad request".to_owned()));
    }
    let request: Value = match serde_json::from_slice(payload) {
        Ok(request) => request,
        Err(error) => {
            let detail = if strict && error.is_eof() {
                "unexpected EOF".to_owned()
            } else {
                js_go_json_syntax_error_detail(payload, &error)
                    .unwrap_or_else(|| "invalid JSON".to_owned())
            };
            return Err((400, 10025, format!("invalid JSON: {detail}")));
        }
    };
    if strict {
        if let Ok(ordered) = serde_json::from_slice::<JsOrderedJsonObject>(payload) {
            for (key, _) in ordered.0 {
                if !key.eq_ignore_ascii_case("seq") && !key.eq_ignore_ascii_case("no_erase") {
                    return Err((
                        400,
                        10025,
                        format!("invalid JSON: json: unknown field \"{key}\""),
                    ));
                }
            }
        }
    }
    let map = match &request {
        Value::Null => return Ok((0, false)),
        Value::Object(map) if map.is_empty() => {
            return Err((400, 10003, "bad request".to_owned()));
        }
        Value::Object(map) => map,
        other => {
            return Err((
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal {} into Go value of type server.JSApiMsgDeleteRequest",
                    js_json_go_kind(other)
                ),
            ));
        }
    };
    let seq = match map
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("seq"))
        .map(|(_, value)| value)
    {
        None | Some(Value::Null) => 0,
        Some(Value::Number(number)) => match number.as_u64() {
            Some(seq) => seq,
            None => {
                return Err((
                    400,
                    10025,
                    format!(
                        "invalid JSON: json: cannot unmarshal number {number} into Go struct field JSApiMsgDeleteRequest.seq of type uint64"
                    ),
                ));
            }
        },
        Some(other) => {
            return Err((
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field JSApiMsgDeleteRequest.seq of type uint64",
                    js_json_go_kind(other)
                ),
            ));
        }
    };
    let no_erase = match map
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("no_erase"))
        .map(|(_, value)| value)
    {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(other) => {
            return Err((
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field JSApiMsgDeleteRequest.no_erase of type bool",
                    js_json_go_kind(other)
                ),
            ));
        }
    };
    Ok((seq, no_erase))
}

struct JsMsgGetRequest {
    seq: u64,
    last_by_subj: Option<String>,
    next_by_subj: Option<String>,
    batch: i64,
    max_bytes: i64,
    start_time: Option<String>,
    no_header: bool,
}

fn js_msg_get_field<'a>(map: &'a serde_json::Map<String, Value>, name: &str) -> Option<&'a Value> {
    map.iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value)
}

fn js_msg_get_number_error(
    number: &serde_json::Number,
    field: &str,
    go_type: &str,
) -> (i64, i64, String) {
    (
        400,
        10025,
        format!(
            "invalid JSON: json: cannot unmarshal number {number} into Go struct field JSApiMsgGetRequest.{field} of type {go_type}"
        ),
    )
}

fn js_msg_get_type_error(value: &Value, field: &str, go_type: &str) -> (i64, i64, String) {
    (
        400,
        10025,
        format!(
            "invalid JSON: json: cannot unmarshal {} into Go struct field JSApiMsgGetRequest.{field} of type {go_type}",
            js_json_go_kind(value)
        ),
    )
}

fn js_msg_get_u64_field(
    map: &serde_json::Map<String, Value>,
    field: &str,
) -> Result<u64, (i64, i64, String)> {
    match js_msg_get_field(map, field) {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Number(number)) => number
            .as_u64()
            .ok_or_else(|| js_msg_get_number_error(number, field, "uint64")),
        Some(other) => Err(js_msg_get_type_error(other, field, "uint64")),
    }
}

fn js_msg_get_i64_field(
    map: &serde_json::Map<String, Value>,
    field: &str,
) -> Result<i64, (i64, i64, String)> {
    match js_msg_get_field(map, field) {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Number(number)) => number
            .as_i64()
            .ok_or_else(|| js_msg_get_number_error(number, field, "int")),
        Some(other) => Err(js_msg_get_type_error(other, field, "int")),
    }
}

fn js_msg_get_string_field(
    map: &serde_json::Map<String, Value>,
    field: &str,
) -> Result<Option<String>, (i64, i64, String)> {
    match js_msg_get_field(map, field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(other) => Err(js_msg_get_type_error(other, field, "string")),
    }
}

fn js_msg_get_bool_field(
    map: &serde_json::Map<String, Value>,
    field: &str,
) -> Result<bool, (i64, i64, String)> {
    match js_msg_get_field(map, field) {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(value)) => Ok(*value),
        Some(other) => Err(js_msg_get_type_error(other, field, "bool")),
    }
}

fn js_msg_get_time_field(
    map: &serde_json::Map<String, Value>,
    field: &str,
) -> Result<Option<String>, (i64, i64, String)> {
    let value = match js_msg_get_field(map, field) {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::String(value)) => value.clone(),
        Some(other) => return Err(js_msg_get_type_error(other, field, "time.Time")),
    };
    if let Some(error) = js_go_rfc3339_parse_error(&value) {
        return Err((400, 10025, format!("invalid JSON: {error}")));
    }
    if time::OffsetDateTime::parse(&value, &time::format_description::well_known::Rfc3339).is_err()
    {
        return Err((
            400,
            10025,
            format!("invalid JSON: parsing time \"{value}\""),
        ));
    }
    Ok(Some(value))
}

fn js_parse_msg_get_request(
    payload: &[u8],
    strict: bool,
) -> Result<JsMsgGetRequest, (i64, i64, String)> {
    if payload.is_empty() || payload == b"{}" {
        return Err((400, 10003, "bad request".to_owned()));
    }
    let value: Value = match serde_json::from_slice(payload) {
        Ok(value) => value,
        Err(error) => {
            let detail = if strict && error.is_eof() {
                "unexpected EOF".to_owned()
            } else {
                js_go_json_syntax_error_detail(payload, &error)
                    .unwrap_or_else(|| "invalid JSON".to_owned())
            };
            return Err((400, 10025, format!("invalid JSON: {detail}")));
        }
    };
    if strict {
        if let Ok(ordered) = serde_json::from_slice::<JsOrderedJsonObject>(payload) {
            for (key, _) in ordered.0 {
                if ![
                    "seq",
                    "last_by_subj",
                    "next_by_subj",
                    "batch",
                    "max_bytes",
                    "start_time",
                    "multi_last",
                    "up_to_seq",
                    "up_to_time",
                    "no_hdr",
                ]
                .iter()
                .any(|known| key.eq_ignore_ascii_case(known))
                {
                    return Err((
                        400,
                        10025,
                        format!("invalid JSON: json: unknown field \"{key}\""),
                    ));
                }
            }
        }
    }
    let map = match &value {
        Value::Null => {
            return Ok(JsMsgGetRequest {
                seq: 0,
                last_by_subj: None,
                next_by_subj: None,
                batch: 0,
                max_bytes: 0,
                start_time: None,
                no_header: false,
            });
        }
        Value::Object(map) if map.is_empty() => {
            return Err((400, 10003, "bad request".to_owned()));
        }
        Value::Object(map) => map,
        other => {
            return Err((
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal {} into Go value of type server.JSApiMsgGetRequest",
                    js_json_go_kind(other)
                ),
            ));
        }
    };
    let seq = js_msg_get_u64_field(map, "seq")?;
    let last_by_subj = js_msg_get_string_field(map, "last_by_subj")?;
    let next_by_subj = js_msg_get_string_field(map, "next_by_subj")?;
    let batch = js_msg_get_i64_field(map, "batch")?;
    let max_bytes = js_msg_get_i64_field(map, "max_bytes")?;
    let start_time = js_msg_get_time_field(map, "start_time")?;
    let no_header = js_msg_get_bool_field(map, "no_hdr")?;
    let _ = js_msg_get_u64_field(map, "up_to_seq")?;
    let _ = js_msg_get_time_field(map, "up_to_time")?;
    if let Some(Value::Array(subjects)) = js_msg_get_field(map, "multi_last") {
        if subjects
            .iter()
            .any(|value| !matches!(value, Value::Null | Value::String(_)))
        {
            return Err((
                400,
                10025,
                "invalid JSON: json: cannot unmarshal into Go struct field JSApiMsgGetRequest.multi_last of type string"
                    .to_owned(),
            ));
        }
    } else if let Some(other) = js_msg_get_field(map, "multi_last") {
        if !other.is_null() {
            return Err(js_msg_get_type_error(other, "multi_last", "[]string"));
        }
    }
    Ok(JsMsgGetRequest {
        seq,
        last_by_subj,
        next_by_subj,
        batch,
        max_bytes,
        start_time,
        no_header,
    })
}

fn js_msg_get_start_sequence(stream: &JsStream, start: &str) -> u64 {
    let Ok(start) =
        time::OffsetDateTime::parse(start, &time::format_description::well_known::Rfc3339)
    else {
        return stream.last_seq.saturating_add(1);
    };
    let Some(first) = stream.messages.values().next() else {
        return stream.last_seq.saturating_add(1);
    };
    if let Ok(first_time) =
        time::OffsetDateTime::parse(&first.time, &time::format_description::well_known::Rfc3339)
    {
        if start <= first_time {
            return first.seq;
        }
    }
    stream
        .messages
        .values()
        .find(|message| {
            time::OffsetDateTime::parse(
                &message.time,
                &time::format_description::well_known::Rfc3339,
            )
            .is_ok_and(|message_time| message_time >= start)
        })
        .map(|message| message.seq)
        .unwrap_or_else(|| stream.last_seq.saturating_add(1))
}

struct JsStreamPurgeRequest {
    seq: Option<u64>,
    filter: Option<String>,
    keep: Option<u64>,
}

fn js_is_json_object_or_array(payload: &[u8]) -> bool {
    payload
        .iter()
        .find(|byte| !matches!(byte, b' ' | b'\t' | b'\n' | b'\r'))
        .is_some_and(|byte| matches!(byte, b'{' | b'['))
}

fn js_stream_purge_number_error(number: &serde_json::Number, field: &str) -> (i64, i64, String) {
    (
        400,
        10025,
        format!(
            "invalid JSON: json: cannot unmarshal number {number} into Go struct field JSApiStreamPurgeRequest.{field} of type uint64"
        ),
    )
}

fn js_stream_purge_type_error(value: &Value, field: &str, go_type: &str) -> (i64, i64, String) {
    (
        400,
        10025,
        format!(
            "invalid JSON: json: cannot unmarshal {} into Go struct field JSApiStreamPurgeRequest.{field} of type {go_type}",
            js_json_go_kind(value)
        ),
    )
}

fn js_parse_stream_purge_request(
    payload: &[u8],
    strict: bool,
) -> Result<Option<JsStreamPurgeRequest>, (i64, i64, String)> {
    if !js_is_json_object_or_array(payload) {
        return Ok(None);
    }
    let value: Value = match serde_json::from_slice(payload) {
        Ok(value) => value,
        Err(error) => {
            let detail = if strict && error.is_eof() {
                "unexpected EOF".to_owned()
            } else {
                js_go_json_syntax_error_detail(payload, &error)
                    .unwrap_or_else(|| "invalid JSON".to_owned())
            };
            return Err((400, 10025, format!("invalid JSON: {detail}")));
        }
    };
    if strict {
        if let Ok(ordered) = serde_json::from_slice::<JsOrderedJsonObject>(payload) {
            for (key, _) in ordered.0 {
                if !["seq", "filter", "keep"]
                    .iter()
                    .any(|known| key.eq_ignore_ascii_case(known))
                {
                    return Err((
                        400,
                        10025,
                        format!("invalid JSON: json: unknown field \"{key}\""),
                    ));
                }
            }
        }
    }
    let Value::Object(map) = &value else {
        return Err((
            400,
            10025,
            format!(
                "invalid JSON: json: cannot unmarshal {} into Go value of type server.JSApiStreamPurgeRequest",
                js_json_go_kind(&value)
            ),
        ));
    };
    let field = |name: &str| {
        map.iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value)
    };
    let seq = match field("seq") {
        None | Some(Value::Null) => None,
        Some(Value::Number(number)) => match number.as_u64() {
            Some(value) => (value > 0).then_some(value),
            None => return Err(js_stream_purge_number_error(number, "seq")),
        },
        Some(other) => return Err(js_stream_purge_type_error(other, "seq", "uint64")),
    };
    let filter = match field("filter") {
        None | Some(Value::Null) => None,
        Some(Value::String(value)) => (!value.is_empty()).then(|| value.clone()),
        Some(other) => return Err(js_stream_purge_type_error(other, "filter", "string")),
    };
    let keep = match field("keep") {
        None | Some(Value::Null) => None,
        Some(Value::Number(number)) => match number.as_u64() {
            Some(value) => (value > 0).then_some(value),
            None => return Err(js_stream_purge_number_error(number, "keep")),
        },
        Some(other) => return Err(js_stream_purge_type_error(other, "keep", "uint64")),
    };
    if seq.is_some() && keep.is_some() {
        return Err((400, 10003, "bad request".to_owned()));
    }
    Ok(Some(JsStreamPurgeRequest { seq, filter, keep }))
}

fn js_stream_purge_error(code: i64, err_code: i64, description: &str) -> Vec<u8> {
    serde_json::json!({
        "type": "io.nats.jetstream.api.v1.stream_purge_response",
        "error": {
            "code": code,
            "err_code": err_code,
            "description": description,
        },
        "purged": 0,
    })
    .to_string()
    .into_bytes()
}

struct JsStreamPageRequest {
    offset: i64,
    subject: Option<String>,
}

fn js_parse_stream_page_request(
    payload: &[u8],
    strict: bool,
    is_names: bool,
) -> Result<JsStreamPageRequest, (i64, i64, String)> {
    if !js_is_json_object_or_array(payload) {
        return Ok(JsStreamPageRequest {
            offset: 0,
            subject: None,
        });
    }
    let struct_name = if is_names {
        "JSApiStreamNamesRequest"
    } else {
        "JSApiStreamListRequest"
    };
    let value: Value = match serde_json::from_slice(payload) {
        Ok(value) => value,
        Err(error) => {
            let detail = if strict && error.is_eof() {
                "unexpected EOF".to_owned()
            } else {
                js_go_json_syntax_error_detail(payload, &error)
                    .unwrap_or_else(|| "invalid JSON".to_owned())
            };
            return Err((400, 10025, format!("invalid JSON: {detail}")));
        }
    };
    if strict {
        if let Ok(ordered) = serde_json::from_slice::<JsOrderedJsonObject>(payload) {
            for (key, _) in ordered.0 {
                if !["offset", "subject"]
                    .iter()
                    .any(|known| key.eq_ignore_ascii_case(known))
                {
                    return Err((
                        400,
                        10025,
                        format!("invalid JSON: json: unknown field \"{key}\""),
                    ));
                }
            }
        }
    }
    let Value::Object(map) = &value else {
        return Err((
            400,
            10025,
            format!(
                "invalid JSON: json: cannot unmarshal {} into Go value of type server.{struct_name}",
                js_json_go_kind(&value)
            ),
        ));
    };
    let field = |name: &str| {
        map.iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value)
    };
    let offset = match field("offset") {
        None | Some(Value::Null) => 0,
        Some(Value::Number(number)) => number.as_i64().ok_or_else(|| {
            (
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal number {number} into Go struct field {struct_name}.offset of type int"
                ),
            )
        })?,
        Some(other) => {
            return Err((
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field {struct_name}.offset of type int",
                    js_json_go_kind(other)
                ),
            ));
        }
    };
    let subject = match field("subject") {
        None | Some(Value::Null) => None,
        Some(Value::String(value)) => (!value.is_empty()).then(|| value.clone()),
        Some(other) => {
            return Err((
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field {struct_name}.subject of type string",
                    js_json_go_kind(other)
                ),
            ));
        }
    };
    Ok(JsStreamPageRequest { offset, subject })
}

fn js_stream_page_error(is_names: bool, code: i64, err_code: i64, description: &str) -> Vec<u8> {
    let kind = if is_names {
        "stream_names_response"
    } else {
        "stream_list_response"
    };
    serde_json::json!({
        "type": format!("io.nats.jetstream.api.v1.{kind}"),
        "error": {
            "code": code,
            "err_code": err_code,
            "description": description,
        },
        "total": 0,
        "offset": 0,
        "limit": 0,
        "streams": if is_names { Value::Null } else { serde_json::json!([]) },
    })
    .to_string()
    .into_bytes()
}

struct JsConsumerPageRequest {
    offset: i64,
}

fn js_parse_consumer_page_request(
    payload: &[u8],
    strict: bool,
) -> Result<JsConsumerPageRequest, (i64, i64, String)> {
    if !js_is_json_object_or_array(payload) {
        return Ok(JsConsumerPageRequest { offset: 0 });
    }
    let value: Value = match serde_json::from_slice(payload) {
        Ok(value) => value,
        Err(error) => {
            let detail = if strict && error.is_eof() {
                "unexpected EOF".to_owned()
            } else {
                js_go_json_syntax_error_detail(payload, &error)
                    .unwrap_or_else(|| "invalid JSON".to_owned())
            };
            return Err((400, 10025, format!("invalid JSON: {detail}")));
        }
    };
    if strict {
        if let Ok(ordered) = serde_json::from_slice::<JsOrderedJsonObject>(payload) {
            for (key, _) in ordered.0 {
                if !key.eq_ignore_ascii_case("offset") {
                    return Err((
                        400,
                        10025,
                        format!("invalid JSON: json: unknown field \"{key}\""),
                    ));
                }
            }
        }
    }
    let Value::Object(map) = &value else {
        return Err((
            400,
            10025,
            format!(
                "invalid JSON: json: cannot unmarshal {} into Go value of type server.JSApiConsumersRequest",
                js_json_go_kind(&value)
            ),
        ));
    };
    let offset = match map
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("offset"))
        .map(|(_, value)| value)
    {
        None | Some(Value::Null) => 0,
        Some(Value::Number(number)) => number.as_i64().ok_or_else(|| {
            (
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal number {number} into Go struct field JSApiConsumersRequest.offset of type int"
                ),
            )
        })?,
        Some(other) => {
            return Err((
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field JSApiConsumersRequest.offset of type int",
                    js_json_go_kind(other)
                ),
            ));
        }
    };
    Ok(JsConsumerPageRequest { offset })
}

fn js_consumer_page_error(is_list: bool, code: i64, err_code: i64, description: &str) -> Vec<u8> {
    let kind = if is_list {
        "consumer_list_response"
    } else {
        "consumer_names_response"
    };
    serde_json::json!({
        "type": format!("io.nats.jetstream.api.v1.{kind}"),
        "error": {
            "code": code,
            "err_code": err_code,
            "description": description,
        },
        "total": 0,
        "offset": 0,
        "limit": 0,
        "consumers": [],
    })
    .to_string()
    .into_bytes()
}

fn js_time_utc_string(value: time::OffsetDateTime) -> Option<String> {
    value
        .to_offset(time::UtcOffset::UTC)
        .format(&time::format_description::well_known::Rfc3339)
        .ok()
}

fn js_pause_deadline(config: &Value) -> Option<time::OffsetDateTime> {
    config
        .get("pause_until")
        .and_then(Value::as_str)
        .and_then(|value| {
            time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).ok()
        })
}

fn js_consumer_pause_deadline(consumer: &JsConsumer) -> Option<time::OffsetDateTime> {
    js_pause_deadline(&consumer.config)
}

fn js_consumer_is_paused(consumer: &JsConsumer) -> bool {
    js_consumer_pause_deadline(consumer)
        .is_some_and(|deadline| time::OffsetDateTime::now_utc() < deadline)
}

fn js_parse_consumer_pause_request(
    payload: &[u8],
    strict: bool,
) -> Result<Option<time::OffsetDateTime>, (i64, i64, String)> {
    if !js_is_json_object_or_array(payload) {
        return Ok(None);
    }
    let value: Value = match serde_json::from_slice(payload) {
        Ok(value) => value,
        Err(error) => {
            let detail = if strict && error.is_eof() {
                "unexpected EOF".to_owned()
            } else {
                js_go_json_syntax_error_detail(payload, &error)
                    .unwrap_or_else(|| "invalid JSON".to_owned())
            };
            return Err((400, 10025, format!("invalid JSON: {detail}")));
        }
    };
    if strict {
        if let Ok(ordered) = serde_json::from_slice::<JsOrderedJsonObject>(payload) {
            for (key, _) in ordered.0 {
                if !key.eq_ignore_ascii_case("pause_until") {
                    return Err((
                        400,
                        10025,
                        format!("invalid JSON: json: unknown field \"{key}\""),
                    ));
                }
            }
        }
    }
    let Value::Object(map) = &value else {
        return Err((
            400,
            10025,
            format!(
                "invalid JSON: json: cannot unmarshal {} into Go value of type server.JSApiConsumerPauseRequest",
                js_json_go_kind(&value)
            ),
        ));
    };
    let pause_until = map
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("pause_until"))
        .map(|(_, value)| value);
    match pause_until {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => {
            if let Some(error) = js_go_rfc3339_parse_error(value) {
                return Err((400, 10025, format!("invalid JSON: {error}")));
            }
            time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
                .map(Some)
                .map_err(|_| {
                    (
                        400,
                        10025,
                        format!("invalid JSON: parsing time \"{value}\""),
                    )
                })
        }
        Some(other) => Err((
            400,
            10025,
            format!(
                "invalid JSON: json: cannot unmarshal {} into Go struct field JSApiConsumerPauseRequest.pause_until of type time.Time",
                js_json_go_kind(other)
            ),
        )),
    }
}

fn js_consumer_pause_error(code: i64, err_code: i64, description: &str) -> Vec<u8> {
    serde_json::json!({
        "type": "io.nats.jetstream.api.v1.consumer_pause_response",
        "error": {
            "code": code,
            "err_code": err_code,
            "description": description,
        },
        "paused": false,
        "pause_until": "0001-01-01T00:00:00Z",
    })
    .to_string()
    .into_bytes()
}

fn js_parse_consumer_unpin_request(payload: &[u8]) -> Result<String, (i64, i64, String)> {
    if payload.is_empty() {
        return Err((
            400,
            10025,
            "invalid JSON: unexpected end of JSON input".to_owned(),
        ));
    }
    let value: Value = match serde_json::from_slice(payload) {
        Ok(value) => value,
        Err(error) => {
            let detail = js_go_json_syntax_error_detail(payload, &error)
                .unwrap_or_else(|| "invalid JSON".to_owned());
            return Err((400, 10025, format!("invalid JSON: {detail}")));
        }
    };
    match &value {
        // Go's json.Unmarshal treats a top-level null into a struct as a no-op.
        Value::Null => Ok(String::new()),
        Value::Object(map) => {
            let group = map
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case("group"))
                .map(|(_, value)| value);
            match group {
                None | Some(Value::Null) => Ok(String::new()),
                Some(Value::String(group)) => Ok(group.clone()),
                Some(other) => Err((
                    400,
                    10025,
                    format!(
                        "invalid JSON: json: cannot unmarshal {} into Go struct field JSApiConsumerUnpinRequest.group of type string",
                        js_json_go_kind(other)
                    ),
                )),
            }
        }
        other => Err((
            400,
            10025,
            format!(
                "invalid JSON: json: cannot unmarshal {} into Go value of type server.JSApiConsumerUnpinRequest",
                js_json_go_kind(other)
            ),
        )),
    }
}

fn js_parse_consumer_reset_request(payload: &[u8]) -> Result<u64, (i64, i64, String)> {
    if payload.is_empty() {
        return Ok(0);
    }
    let value: Value = match serde_json::from_slice(payload) {
        Ok(value) => value,
        Err(error) => {
            let detail = js_go_json_syntax_error_detail(payload, &error)
                .unwrap_or_else(|| "invalid JSON".to_owned());
            return Err((400, 10025, format!("invalid JSON: {detail}")));
        }
    };
    match value {
        Value::Null => Ok(0),
        Value::Object(map) => match map.get("seq") {
            None | Some(Value::Null) => Ok(0),
            Some(Value::Number(number)) => number.as_u64().ok_or_else(|| {
                (
                    400,
                    10025,
                    format!(
                        "invalid JSON: json: cannot unmarshal number {number} into Go struct field JSApiConsumerResetRequest.seq of type uint64"
                    ),
                )
            }),
            Some(other) => Err((
                400,
                10025,
                format!(
                    "invalid JSON: json: cannot unmarshal {} into Go struct field JSApiConsumerResetRequest.seq of type uint64",
                    js_json_go_kind(other)
                ),
            )),
        },
        other => Err((
            400,
            10025,
            format!(
                "invalid JSON: json: cannot unmarshal {} into Go value of type server.JSApiConsumerResetRequest",
                js_json_go_kind(&other)
            ),
        )),
    }
}

fn js_consumer_reset_error(code: i64, err_code: i64, description: &str) -> Vec<u8> {
    serde_json::json!({
        "type": "io.nats.jetstream.api.v1.consumer_reset_response",
        "error": {
            "code": code,
            "err_code": err_code,
            "description": description,
        },
        "reset_seq": 0,
    })
    .to_string()
    .into_bytes()
}

fn js_consumer_reset_sequence(
    stream: &JsStream,
    consumer: &JsConsumer,
    requested: u64,
) -> Result<u64, &'static str> {
    let mut seq = if requested == 0 {
        consumer.ack_floor_stream_seq.saturating_add(1)
    } else {
        let policy = consumer
            .config
            .get("deliver_policy")
            .and_then(Value::as_str)
            .unwrap_or("all");
        match policy {
            "all" => requested,
            "by_start_sequence" => {
                let opt_start_seq = consumer
                    .config
                    .get("opt_start_seq")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if requested < opt_start_seq {
                    return Err("below start seq");
                }
                requested
            }
            "by_start_time" => {
                let Some(opt_start_time) = consumer
                    .config
                    .get("opt_start_time")
                    .and_then(Value::as_str)
                else {
                    return Err("not allowed");
                };
                let nseq = js_msg_get_start_sequence(stream, opt_start_time);
                if requested < nseq {
                    return Err("below start time");
                }
                requested
            }
            _ => return Err("not allowed"),
        }
    };
    if seq == 0 {
        seq = 1;
    }
    Ok(seq)
}

fn js_is_empty_request(payload: &[u8]) -> bool {
    if payload.is_empty() || payload == b"{}" {
        return true;
    }
    matches!(
        serde_json::from_slice::<Value>(payload),
        Ok(Value::Object(map)) if map.is_empty()
    )
}

const JS_DIRECT_GET_NO_RESPONDERS: &[u8] = b"NATS/1.0 503 No Responders\r\n\r\n";
const JS_DIRECT_GET_NOT_FOUND: &[u8] = b"NATS/1.0 404 Message Not Found\r\n\r\n";
const JS_DIRECT_GET_EMPTY_REQUEST: &[u8] = b"NATS/1.0 408 Empty Request\r\n\r\n";
const JS_DIRECT_GET_MALFORMED_REQUEST: &[u8] = b"NATS/1.0 408 Malformed Request\r\n\r\n";
const JS_DIRECT_GET_BAD_REQUEST: &[u8] = b"NATS/1.0 408 Bad Request\r\n\r\n";
const JS_DIRECT_GET_NO_RESULTS: &[u8] = b"NATS/1.0 404 No Results\r\n\r\n";
const JS_DIRECT_GET_TOO_MANY_RESULTS: &[u8] = b"NATS/1.0 413 Too Many Results\r\n\r\n";

#[derive(Default)]
struct JsDirectGetRequest {
    seq: u64,
    last_by_subj: Option<String>,
    next_by_subj: Option<String>,
    batch: i64,
    max_bytes: i64,
    start_time: Option<String>,
    multi_last: Vec<String>,
    up_to_seq: u64,
    up_to_time: Option<String>,
    no_header: bool,
}

fn js_parse_direct_get_payload(payload: &[u8]) -> Result<JsDirectGetRequest, &'static [u8]> {
    let value: Value =
        serde_json::from_slice(payload).map_err(|_| JS_DIRECT_GET_MALFORMED_REQUEST)?;
    let map = match value {
        Value::Null => return Ok(JsDirectGetRequest::default()),
        Value::Object(map) => map,
        _ => return Err(JS_DIRECT_GET_MALFORMED_REQUEST),
    };
    let seq = js_msg_get_u64_field(&map, "seq").map_err(|_| JS_DIRECT_GET_MALFORMED_REQUEST)?;
    let last_by_subj = js_msg_get_string_field(&map, "last_by_subj")
        .map_err(|_| JS_DIRECT_GET_MALFORMED_REQUEST)?;
    let next_by_subj = js_msg_get_string_field(&map, "next_by_subj")
        .map_err(|_| JS_DIRECT_GET_MALFORMED_REQUEST)?;
    let batch = js_msg_get_i64_field(&map, "batch").map_err(|_| JS_DIRECT_GET_MALFORMED_REQUEST)?;
    let max_bytes =
        js_msg_get_i64_field(&map, "max_bytes").map_err(|_| JS_DIRECT_GET_MALFORMED_REQUEST)?;
    let start_time =
        js_msg_get_time_field(&map, "start_time").map_err(|_| JS_DIRECT_GET_MALFORMED_REQUEST)?;
    let up_to_seq =
        js_msg_get_u64_field(&map, "up_to_seq").map_err(|_| JS_DIRECT_GET_MALFORMED_REQUEST)?;
    let up_to_time =
        js_msg_get_time_field(&map, "up_to_time").map_err(|_| JS_DIRECT_GET_MALFORMED_REQUEST)?;
    let no_header =
        js_msg_get_bool_field(&map, "no_hdr").map_err(|_| JS_DIRECT_GET_MALFORMED_REQUEST)?;
    let multi_last = match js_msg_get_field(&map, "multi_last") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(values)) => {
            let mut subjects = Vec::with_capacity(values.len());
            for value in values {
                match value {
                    Value::Null => subjects.push(String::new()),
                    Value::String(subject) => subjects.push(subject.clone()),
                    _ => return Err(JS_DIRECT_GET_MALFORMED_REQUEST),
                }
            }
            subjects
        }
        Some(_) => return Err(JS_DIRECT_GET_MALFORMED_REQUEST),
    };
    Ok(JsDirectGetRequest {
        seq,
        last_by_subj,
        next_by_subj,
        batch,
        max_bytes,
        start_time,
        multi_last,
        up_to_seq,
        up_to_time,
        no_header,
    })
}

fn js_parse_direct_get_request(
    payload: &[u8],
    subject_suffix: Option<&str>,
) -> Result<JsDirectGetRequest, &'static [u8]> {
    let mut request = if payload.is_empty() {
        JsDirectGetRequest::default()
    } else {
        js_parse_direct_get_payload(payload)?
    };
    let has_last = request
        .last_by_subj
        .as_deref()
        .is_some_and(|subject| !subject.is_empty());
    let has_next = request
        .next_by_subj
        .as_deref()
        .is_some_and(|subject| !subject.is_empty());
    if let Some(subject) = subject_suffix {
        if subject.is_empty()
            || has_last
            || has_next
            || !request.multi_last.is_empty()
            || request.seq != 0
            || request.batch != 0
            || request.start_time.is_some()
            || request.up_to_seq != 0
            || request.up_to_time.is_some()
        {
            return Err(JS_DIRECT_GET_BAD_REQUEST);
        }
        request.last_by_subj = Some(subject.to_owned());
        return Ok(request);
    }
    if request.seq == 0
        && !has_last
        && !has_next
        && request.multi_last.is_empty()
        && request.start_time.is_none()
    {
        return Err(JS_DIRECT_GET_EMPTY_REQUEST);
    }
    if (request.seq > 0 && (has_last || request.start_time.is_some()))
        || (request.start_time.is_some() && has_last)
        || (has_last && has_next)
        || (has_last && request.batch > 0)
        || (has_last && !request.multi_last.is_empty())
        || (has_next && !request.multi_last.is_empty())
        || (request.up_to_seq > 0 && request.up_to_time.is_some())
    {
        return Err(JS_DIRECT_GET_BAD_REQUEST);
    }
    Ok(request)
}

fn js_direct_get_batch_selection(
    stream: &JsStream,
    request: &JsDirectGetRequest,
) -> (Vec<JsMessage>, u64) {
    let start = match request.start_time.as_deref() {
        Some(start) => js_msg_get_start_sequence(stream, start),
        None => request.seq,
    };
    let filter = request
        .next_by_subj
        .as_deref()
        .filter(|subject| !subject.is_empty());
    let limit = if request.batch > 0 {
        usize::try_from(request.batch).unwrap_or(usize::MAX)
    } else {
        0
    };
    let mut pending = 0u64;
    let mut selected = Vec::new();
    for message in stream.messages.values() {
        if message.seq < start {
            continue;
        }
        if filter.is_some_and(|filter| !subject_matches_filter(&message.subject, filter)) {
            continue;
        }
        pending += 1;
        if selected.len() < limit {
            selected.push(message.clone());
        }
    }
    (selected, pending)
}

fn js_direct_get_message_headers(
    stream_name: &str,
    message: &JsMessage,
    batch: Option<(u64, u64)>,
) -> Vec<u8> {
    let mut headers = String::from("NATS/1.0\r\n");
    if let Some(original) = &message.headers {
        if let Ok(text) = std::str::from_utf8(original) {
            for line in text.lines().skip(1) {
                if !line.trim().is_empty() {
                    headers.push_str(line);
                    headers.push_str("\r\n");
                }
            }
        }
    }
    headers.push_str(&format!(
        "Nats-Stream: {stream_name}\r\nNats-Subject: {}\r\nNats-Sequence: {}\r\nNats-Time-Stamp: {}\r\n",
        message.subject, message.seq, message.time
    ));
    if let Some((num_pending, last_sequence)) = batch {
        headers.push_str(&format!(
            "Nats-Num-Pending: {num_pending}\r\nNats-Last-Sequence: {last_sequence}\r\n"
        ));
    }
    headers.push_str("\r\n");
    headers.into_bytes()
}

fn js_direct_get_multi_selection(
    stream: &JsStream,
    request: &JsDirectGetRequest,
) -> Result<(Vec<JsMessage>, u64, u64), &'static [u8]> {
    let mut up_to_seq = request.up_to_seq;
    if let Some(up_to_time) = request.up_to_time.as_deref() {
        up_to_seq = js_msg_get_start_sequence(stream, up_to_time);
        if up_to_seq <= stream.first_seq {
            return Err(JS_DIRECT_GET_NO_RESULTS);
        }
        up_to_seq -= 1;
    }
    if up_to_seq == 0 {
        up_to_seq = stream.last_seq;
    }
    let mut sequences = Vec::new();
    let mut seen = HashSet::new();
    for filter in &request.multi_last {
        let mut last_by_subject: BTreeMap<&str, u64> = BTreeMap::new();
        for message in stream.messages.values() {
            if message.seq <= up_to_seq && subject_matches_filter(&message.subject, filter) {
                last_by_subject.insert(message.subject.as_str(), message.seq);
            }
        }
        for seq in last_by_subject.values() {
            if seen.insert(*seq) {
                sequences.push(*seq);
            }
        }
        if sequences.len() > 1024 {
            return Err(JS_DIRECT_GET_TOO_MANY_RESULTS);
        }
    }
    if sequences.is_empty() {
        return Err(JS_DIRECT_GET_NO_RESULTS);
    }
    sequences.sort_unstable();
    let total = sequences.len() as u64;
    let skipped = sequences.iter().filter(|seq| **seq < request.seq).count() as u64;
    let messages = sequences
        .into_iter()
        .filter(|seq| *seq >= request.seq)
        .filter_map(|seq| stream.messages.get(&seq).cloned())
        .collect();
    Ok((messages, total.saturating_sub(skipped), up_to_seq))
}

/// Mirrors upstream `removeHeaderStatusIfPresent`: a non-empty status/description
/// after `NATS/1.0` is removed from the JetStream inbound header copy. A header
/// that becomes exactly the empty `NATS/1.0\r\n\r\n` line maps to `None`.
fn js_headers_without_status<'a>(headers: Option<&'a [u8]>) -> Option<Cow<'a, [u8]>> {
    let hdr = headers?;
    let prefix = b"NATS/1.0";
    let Some(cr) = hdr.iter().position(|byte| *byte == b'\r') else {
        return Some(Cow::Borrowed(hdr));
    };
    if !hdr.starts_with(prefix) || cr <= prefix.len() {
        return Some(Cow::Borrowed(hdr));
    }
    let mut normalized = Vec::with_capacity(hdr.len() - (cr - prefix.len()));
    normalized.extend_from_slice(&hdr[..prefix.len()]);
    normalized.extend_from_slice(&hdr[cr..]);
    if normalized.len() == b"NATS/1.0\r\n\r\n".len() {
        return None;
    }
    Some(Cow::Owned(normalized))
}

fn js_expected_u64_header(headers: Option<&[u8]>, name: &str) -> Option<u64> {
    let value = js_header_value(headers, name)?;
    if value.is_empty() {
        return None;
    }
    Some(value.parse::<u64>().unwrap_or(u64::MAX))
}

/// Mirrors upstream `getHeaderKeyIndex`: find an exact key line preceded by
/// CRLF and followed by `:`. The relative-offset `< 2` check is intentionally
/// preserved to match the Go implementation byte-for-byte.
fn header_key_index(hdr: &[u8], key: &[u8]) -> Option<usize> {
    if hdr.is_empty() || key.is_empty() {
        return None;
    }
    let mut offset = 0usize;
    loop {
        let relative = hdr
            .get(offset..)?
            .windows(key.len())
            .position(|window| window == key)?;
        if relative < 2 {
            return None;
        }
        let index = offset + relative;
        if index >= hdr.len() - 1 || hdr[index - 1] != b'\n' || hdr[index - 2] != b'\r' {
            offset = index + key.len();
            continue;
        }
        if index + key.len() >= hdr.len() {
            return None;
        }
        if hdr[index + key.len()] != b':' {
            offset = index + key.len();
            continue;
        }
        return Some(index);
    }
}

/// Upstream `removeHeaderIfPresent(hdr, ClientInfoHdr)` strips every
/// `Nats-Request-Info` line from the inbound JetStream header before the
/// max message size check and storage. Return `None` when only the empty
/// `NATS/1.0\r\n\r\n` header block remains, matching Go's nil result.
fn js_headers_without_request_info<'a>(headers: Option<&'a [u8]>) -> Option<Cow<'a, [u8]>> {
    let hdr = headers?;
    let key = b"Nats-Request-Info";
    if header_key_index(hdr, key).is_none() {
        return Some(Cow::Borrowed(hdr));
    }
    let mut filtered = hdr.to_vec();
    loop {
        let Some(start) = header_key_index(&filtered, key) else {
            return Some(Cow::Owned(filtered));
        };
        let Some(end) = filtered[start..]
            .windows(2)
            .position(|window| window == b"\r\n")
        else {
            return Some(Cow::Owned(filtered));
        };
        filtered.drain(start..start + end + 2);
        if filtered.len() <= b"NATS/1.0\r\n\r\n".len() {
            return None;
        }
    }
}

fn js_rebuild_file_dedup(
    config: &Value,
    messages: &BTreeMap<u64, JsMessage>,
) -> HashMap<String, (u64, tokio::time::Instant)> {
    let window_ns = config
        .get("duplicate_window")
        .and_then(Value::as_u64)
        .unwrap_or(120_000_000_000);
    if window_ns == 0 {
        return HashMap::new();
    }
    let window = Duration::from_nanos(window_ns);
    let now_instant = tokio::time::Instant::now();
    let mut dedup = HashMap::new();
    for (&seq, message) in messages {
        let Some(msg_id) = js_header_value(message.headers.as_deref(), "Nats-Msg-Id") else {
            continue;
        };
        if msg_id.is_empty() {
            continue;
        }
        if now_instant.saturating_duration_since(message.published_at) >= window {
            continue;
        }
        dedup.insert(msg_id.to_owned(), (seq, message.published_at));
    }
    dedup
}

#[allow(clippy::too_many_arguments)]
fn publish_client_message(
    shared: &ServerShared,
    state: &mut State,
    client: &Arc<ClientShared>,
    subject: &str,
    reply: Option<&str>,
    headers: Option<&[u8]>,
    payload: &[u8],
    qsub_choices: &[QueueChoice],
) {
    if shared.config.jetstream && subject.starts_with("$JS.FC.") {
        js_flow_control(state, subject, headers);
        state.persist_file_streams();
        return;
    }
    if shared.config.jetstream && subject.starts_with("$JS.ACK.") {
        js_ack(state, subject, payload, reply);
        state.persist_file_streams();
        return;
    }
    let api_subject = if shared.config.jetstream && subject.starts_with("$JS.API.") {
        Some(subject.to_owned())
    } else if shared.config.jetstream && !shared.config.jetstream_domain.is_empty() {
        let prefix = format!("$JS.{}.API.", shared.config.jetstream_domain);
        subject
            .strip_prefix(&prefix)
            .map(|rest| format!("$JS.API.{rest}"))
    } else {
        None
    };
    if let Some(api_subject) = api_subject {
        if let Some(reply) = reply.filter(|value| !value.is_empty()) {
            let response = handle_js_api(shared, state, &api_subject, payload, Some(reply));
            state.persist_file_streams();
            if response.is_none() && api_subject.starts_with("$JS.API.DIRECT.GET.") {
                state.js_api_metrics_exact = false;
            }
            if let Some(response) = response {
                state.js_api_total = state.js_api_total.saturating_add(1);
                if serde_json::from_slice::<Value>(&response)
                    .ok()
                    .and_then(|value| value.get("error").cloned())
                    .is_some()
                {
                    state.js_api_errors = state.js_api_errors.saturating_add(1);
                }
                state.publish_internal(reply, None, &response);
            }
        }
        return;
    }
    if shared.config.jetstream {
        state.js_expire_for_subject(subject);
        let status_headers = js_headers_without_status(headers);
        let mut js_headers = js_headers_without_request_info(status_headers.as_deref());
        let stream_target = state.js_streams.iter().find_map(|(name, stream)| {
            stream
                .subjects
                .iter()
                .any(|pattern| subject_matches_filter(subject, pattern))
                .then(|| {
                    (
                        name.clone(),
                        stream
                            .config
                            .get("allow_msg_counter")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        stream
                            .config
                            .get("allow_msg_ttl")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        stream
                            .config
                            .get("sealed")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                    )
                })
        });
        // Upstream matches core subscriptions and the stream's internal
        // subscription independently in processInboundClientMsg, so the
        // original message reaches core subscribers even when JetStream
        // rejects it (limits, headers, duplicate, sealed, no-ack errors).
        // Deliver it once here before any JetStream-specific validation and
        // keep the success path free of a second delivery.
        if stream_target.is_some() {
            state.publish_with_responders(
                client,
                subject,
                reply,
                headers,
                payload,
                false,
                shared.config.no_fast_producer_stall,
                qsub_choices,
            );
        }
        let mut counter_stream_name = None;
        let mut allow_counter_stream = false;
        let mut counter_increment = None;
        let mut ttl_invalid = false;
        if let Some((stream_name, allow_counter, allow_ttl, sealed)) = stream_target {
            if sealed {
                js_send_publish_error(
                    state,
                    reply,
                    &stream_name,
                    400,
                    10109,
                    "invalid operation on sealed stream",
                );
                return;
            }
            counter_stream_name = Some(stream_name.clone());
            allow_counter_stream = allow_counter;
            if let Some(raw_increment) = js_header_value(js_headers.as_deref(), "Nats-Incr")
                .filter(|value| !value.is_empty())
            {
                let Some(increment) = JsCounterNumber::parse(raw_increment) else {
                    js_send_publish_error(
                        state,
                        reply,
                        &stream_name,
                        400,
                        10171,
                        "message counter increment is invalid",
                    );
                    return;
                };
                if !allow_counter {
                    js_send_publish_error(
                        state,
                        reply,
                        &stream_name,
                        400,
                        10168,
                        "message counters is disabled",
                    );
                    return;
                }
                if !payload.is_empty() {
                    js_send_publish_error(
                        state,
                        reply,
                        &stream_name,
                        400,
                        10170,
                        "message counter has payload",
                    );
                    return;
                }
                if js_counter_headers_incompatible(js_headers.as_deref()) {
                    js_send_publish_error(
                        state,
                        reply,
                        &stream_name,
                        400,
                        10171,
                        "message counter increment is invalid",
                    );
                    return;
                }
                counter_increment = Some(increment);
            }
            match js_message_ttl(js_headers.as_deref()) {
                Ok(ttl) if ttl != 0 && !allow_ttl => {
                    if let Some(expected_stream) =
                        js_header_value(js_headers.as_deref(), "Nats-Expected-Stream")
                            .filter(|value| !value.is_empty())
                    {
                        if expected_stream != stream_name {
                            js_send_publish_error(
                                state,
                                reply,
                                &stream_name,
                                400,
                                10060,
                                "expected stream does not match",
                            );
                            return;
                        }
                    }
                    js_send_publish_error(
                        state,
                        reply,
                        &stream_name,
                        400,
                        10166,
                        "per-message TTL is disabled",
                    );
                    return;
                }
                Err(()) => ttl_invalid = true,
                _ => {}
            }
            // Upstream processJetStreamMsgWithBatch ensures a message TTL is
            // at least the subject delete marker TTL when delete markers are
            // enabled and max_msgs_per_subject is not 1. The stored header is
            // rewritten to integer seconds (removeHeaderIfPresent + genHeader).
            if let Ok(ttl) = js_message_ttl(js_headers.as_deref()) {
                if ttl > 0 {
                    let (sdm_ttl, max_per_subject) = state
                        .js_streams
                        .get(&stream_name)
                        .map(|stream| {
                            (
                                stream
                                    .config
                                    .get("subject_delete_marker_ttl")
                                    .and_then(Value::as_i64)
                                    .unwrap_or(0)
                                    .max(0),
                                stream
                                    .config
                                    .get("max_msgs_per_subject")
                                    .and_then(Value::as_i64)
                                    .unwrap_or(-1),
                            )
                        })
                        .unwrap_or((0, -1));
                    if sdm_ttl > 0 && max_per_subject != 1 {
                        let minimum_ttl = sdm_ttl / 1_000_000_000;
                        if ttl < minimum_ttl {
                            let removed = js_remove_header(js_headers.as_deref(), "Nats-TTL");
                            js_headers = Some(Cow::Owned(js_set_header(
                                removed.as_deref(),
                                "Nats-TTL",
                                &minimum_ttl.to_string(),
                            )));
                        }
                    }
                }
            }
            match js_validate_publish_schedule(state, &stream_name, subject, js_headers.as_deref())
            {
                Ok(Some(updated)) => js_headers = Some(Cow::Owned(updated)),
                Ok(None) => {}
                Err((code, err_code, description)) => {
                    js_send_publish_error(state, reply, &stream_name, code, err_code, &description);
                    return;
                }
            }
        }
        let expected_subject_sequence =
            js_expected_u64_header(js_headers.as_deref(), "Nats-Expected-Last-Subject-Sequence");
        let sequence_subject_override = js_header_value(
            js_headers.as_deref(),
            "Nats-Expected-Last-Subject-Sequence-Subject",
        )
        .filter(|value| !value.is_empty());
        if expected_subject_sequence.is_some() || sequence_subject_override.is_some() {
            if let Some((stream_name, _)) = state.js_last_subject_sequence(subject) {
                let no_ack = state
                    .js_streams
                    .get(&stream_name)
                    .and_then(|stream| stream.config.get("no_ack"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if let Some(expected) = expected_subject_sequence {
                    let sequence_subject = sequence_subject_override.unwrap_or(subject);
                    let actual = state
                        .js_last_sequence_for_subject_in_stream(&stream_name, sequence_subject);
                    if expected != actual {
                        if !no_ack && let Some(reply) = reply.filter(|value| !value.is_empty()) {
                            let ack = serde_json::json!({
                                "error": {
                                    "code": 400,
                                    "err_code": 10071,
                                    "description": format!("wrong last sequence: {actual}"),
                                },
                                "stream": stream_name,
                                "seq": 0,
                            })
                            .to_string();
                            state.publish_internal(reply, None, ack.as_bytes());
                        }
                        return;
                    }
                } else {
                    if !no_ack && let Some(reply) = reply.filter(|value| !value.is_empty()) {
                        let ack = serde_json::json!({
                            "error": {
                                "code": 400,
                                "err_code": 10193,
                                "description": "missing sequence for expected last sequence per subject",
                            },
                            "stream": stream_name,
                            "seq": 0,
                        })
                        .to_string();
                        state.publish_internal(reply, None, ack.as_bytes());
                    }
                    return;
                }
            }
        }
        let publish_config = state.js_streams.iter().find_map(|(name, stream)| {
            stream
                .subjects
                .iter()
                .any(|pattern| subject_matches_filter(subject, pattern))
                .then(|| {
                    (
                        name.clone(),
                        stream
                            .config
                            .get("max_msg_size")
                            .and_then(Value::as_i64)
                            .unwrap_or(-1),
                        stream
                            .config
                            .get("max_msgs")
                            .and_then(Value::as_i64)
                            .unwrap_or(-1),
                        stream
                            .config
                            .get("max_bytes")
                            .and_then(Value::as_i64)
                            .unwrap_or(-1),
                        stream
                            .config
                            .get("max_msgs_per_subject")
                            .and_then(Value::as_i64)
                            .unwrap_or(-1),
                        stream
                            .config
                            .get("discard_new_per_subject")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        stream
                            .config
                            .get("discard")
                            .and_then(Value::as_str)
                            .unwrap_or("old")
                            .to_owned(),
                        stream
                            .config
                            .get("duplicate_window")
                            .and_then(Value::as_u64)
                            .unwrap_or(120_000_000_000),
                        stream
                            .config
                            .get("allow_rollup_hdrs")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        stream
                            .config
                            .get("deny_purge")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        stream
                            .config
                            .get("storage")
                            .and_then(Value::as_str)
                            .unwrap_or("memory")
                            .to_owned(),
                        stream.messages.len() as i64,
                        stream
                            .messages
                            .values()
                            .map(|message| {
                                js_storage_record_size(
                                    stream
                                        .config
                                        .get("storage")
                                        .and_then(Value::as_str)
                                        .unwrap_or("memory"),
                                    &message.subject,
                                    message.headers.as_deref(),
                                    &message.data,
                                )
                            })
                            .sum::<u64>(),
                        stream
                            .messages
                            .values()
                            .filter(|message| message.subject == subject)
                            .count() as i64,
                        stream
                            .messages
                            .values()
                            .filter(|message| message.subject == subject)
                            .min_by_key(|message| message.seq)
                            .map(|message| {
                                js_storage_record_size(
                                    stream
                                        .config
                                        .get("storage")
                                        .and_then(Value::as_str)
                                        .unwrap_or("memory"),
                                    &message.subject,
                                    message.headers.as_deref(),
                                    &message.data,
                                )
                            }),
                        stream.last_seq,
                        stream.last_msg_id.clone(),
                        stream
                            .config
                            .get("no_ack")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                    )
                })
        });
        let mut counter_ack_total: Option<String> = None;
        let mut counter_payload: Option<Vec<u8>> = None;
        if let Some((
            stream_name,
            max_msg_size,
            max_msgs,
            max_bytes,
            max_msgs_per_subject,
            discard_new_per_subject,
            discard,
            duplicate_window,
            allow_rollup,
            deny_purge,
            storage,
            message_count,
            messages_bytes,
            subject_message_count,
            oldest_subject_record_size,
            last_seq,
            last_msg_id,
            no_ack,
        )) = publish_config
        {
            let subject_at_limit =
                max_msgs_per_subject > 0 && subject_message_count >= max_msgs_per_subject;
            let rollup_rejection: Option<(i64, i64, String)> =
                match js_rollup_value(js_headers.as_deref()) {
                    None => None,
                    Some(rollup_value) => {
                        if !allow_rollup || deny_purge {
                            Some((500, 10111, "rollup not permitted".to_owned()))
                        } else if rollup_value != "sub" && rollup_value != "all" {
                            Some((
                                500,
                                10111,
                                format!("rollup value invalid: {rollup_value:?}"),
                            ))
                        } else {
                            None
                        }
                    }
                };
            let expected_rejection: Option<(i64, i64, String)> = if let Some(expected_stream) =
                js_header_value(js_headers.as_deref(), "Nats-Expected-Stream")
                    .filter(|value| !value.is_empty())
            {
                if expected_stream != stream_name {
                    Some((400, 10060, "expected stream does not match".to_owned()))
                } else {
                    None
                }
            } else {
                let sequence_rejection = if let Some(expected_last) =
                    js_expected_u64_header(js_headers.as_deref(), "Nats-Expected-Last-Sequence")
                {
                    if expected_last != last_seq {
                        Some((400, 10071, format!("wrong last sequence: {last_seq}")))
                    } else {
                        None
                    }
                } else {
                    None
                };
                if sequence_rejection.is_some() {
                    sequence_rejection
                } else if let Some(expected_msg_id) =
                    js_header_value(js_headers.as_deref(), "Nats-Expected-Last-Msg-Id")
                        .filter(|value| !value.is_empty())
                {
                    if expected_msg_id != last_msg_id {
                        Some((400, 10070, format!("wrong last msg ID: {last_msg_id}")))
                    } else {
                        None
                    }
                } else {
                    None
                }
            };
            let header_len = js_headers.as_deref().map_or(0usize, <[u8]>::len);
            let rejection: Option<(i64, i64, String)> = if max_msg_size >= 0
                && (header_len as u64 > max_msg_size as u64
                    || payload.len() as u64 > max_msg_size as u64 - header_len as u64)
            {
                Some((
                    400,
                    10054,
                    "message size exceeds maximum allowed".to_owned(),
                ))
            } else if header_len > usize::from(u16::MAX) {
                Some((
                    400,
                    10097,
                    "header size exceeds maximum allowed of 64k".to_owned(),
                ))
            } else if let Some(rejection) = rollup_rejection {
                Some(rejection)
            } else if let Some(rejection) = expected_rejection {
                Some(rejection)
            } else if allow_counter_stream && counter_increment.is_none() {
                Some((
                    400,
                    10169,
                    "message counter increment is missing".to_owned(),
                ))
            } else if discard == "new"
                && discard_new_per_subject
                && subject_at_limit
                && js_header_value(js_headers.as_deref(), "Nats-Rollup").is_none_or(str::is_empty)
            {
                Some((
                    503,
                    10077,
                    "maximum messages per subject exceeded".to_owned(),
                ))
            } else if discard == "new"
                && max_msgs >= 0
                && message_count >= max_msgs
                && !subject_at_limit
            {
                Some((503, 10077, "maximum messages exceeded".to_owned()))
            } else if discard == "new"
                && max_bytes >= 0
                && messages_bytes.saturating_add(js_storage_record_size(
                    &storage,
                    subject,
                    js_headers.as_deref(),
                    payload,
                )) > max_bytes as u64
                && (!subject_at_limit
                    || oldest_subject_record_size.is_none_or(|old_size| {
                        old_size
                            < js_storage_record_size(
                                &storage,
                                subject,
                                js_headers.as_deref(),
                                payload,
                            )
                    }))
            {
                Some((503, 10077, "maximum bytes exceeded".to_owned()))
            } else {
                None
            };
            if let Some((code, err_code, description)) = rejection {
                if !no_ack && let Some(reply) = reply.filter(|value| !value.is_empty()) {
                    let ack = serde_json::json!({
                        "error": {
                            "code": code,
                            "err_code": err_code,
                            "description": description,
                        },
                        "stream": stream_name,
                        "seq": 0,
                    })
                    .to_string();
                    state.publish_internal(reply, None, ack.as_bytes());
                }
                return;
            }
            if let Some(msg_id) = js_header_value(js_headers.as_deref(), "Nats-Msg-Id") {
                let duplicate = state.js_streams.get(&stream_name).and_then(|stream| {
                    stream
                        .dedup
                        .get(msg_id)
                        .cloned()
                        .filter(|(_, at)| at.elapsed() < Duration::from_nanos(duplicate_window))
                });
                if let Some((seq, _)) = duplicate {
                    if !no_ack && let Some(reply) = reply.filter(|value| !value.is_empty()) {
                        let ack = serde_json::json!({
                            "stream": stream_name,
                            "seq": seq,
                            "duplicate": true,
                        })
                        .to_string();
                        state.publish_internal(reply, None, ack.as_bytes());
                    }
                    return;
                }
            }
            if let (true, Some(stream_name), Some(increment)) = (
                allow_counter_stream,
                counter_stream_name.as_deref(),
                counter_increment.as_ref(),
            ) {
                let total = match state
                    .js_streams
                    .get(stream_name)
                    .map(|stream| js_counter_next_total(stream, subject, increment))
                {
                    Some(Ok(total)) => total,
                    _ => {
                        js_send_publish_error(
                            state,
                            reply,
                            stream_name,
                            400,
                            10172,
                            "message counter is broken",
                        );
                        return;
                    }
                };
                let generated = format!("{{\"val\":\"{total}\"}}").into_bytes();
                if max_msg_size >= 0
                    && (header_len as u64 > max_msg_size as u64
                        || generated.len() as u64 > max_msg_size as u64 - header_len as u64)
                {
                    js_send_publish_error(
                        state,
                        reply,
                        stream_name,
                        400,
                        10054,
                        "message size exceeds maximum allowed",
                    );
                    return;
                }
                counter_ack_total = Some(total);
                counter_payload = Some(generated);
            }
            if ttl_invalid {
                js_send_publish_error(
                    state,
                    reply,
                    &stream_name,
                    400,
                    10165,
                    "invalid per-message TTL",
                );
                return;
            }
        }
        if let Some(stored) = state.js_store_message(
            subject,
            js_headers.as_deref(),
            counter_payload.as_deref().unwrap_or(payload),
        ) {
            let JsStoreOutcome {
                stream,
                seq,
                stored_subject,
                republish,
            } = stored;
            if let Some(republish) = republish {
                let internal = js_internal_publish_client(shared);
                publish_client_message(
                    shared,
                    state,
                    &internal,
                    &republish.subject,
                    None,
                    Some(&republish.headers),
                    &republish.payload,
                    &[],
                );
            }
            js_push_new_messages(state, &stream, &stored_subject);
            js_service_pull_waiters_for_stream(state, &stream);
            let no_ack = state
                .js_streams
                .get(&stream)
                .and_then(|stream| stream.config.get("no_ack"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if !no_ack && let Some(reply) = reply.filter(|value| !value.is_empty()) {
                let ack = if let Some(total) = counter_ack_total.as_deref() {
                    serde_json::json!({"stream": stream, "seq": seq, "val": total}).to_string()
                } else {
                    serde_json::json!({"stream": stream, "seq": seq}).to_string()
                };
                state.publish_internal(reply, None, ack.as_bytes());
            }
            state.persist_file_streams();
            return;
        }
    }
    state.publish(
        client,
        subject,
        reply,
        headers,
        payload,
        shared.config.no_fast_producer_stall,
        qsub_choices,
    );
}

async fn monitor_loop(
    listener: TcpListener,
    shared: Arc<ServerShared>,
    shutdown: watch::Receiver<bool>,
) {
    let mut tasks = JoinSet::new();
    loop {
        let mut wait_for_shutdown = shutdown.clone();
        tokio::select! {
            _ = wait_for_shutdown.wait_for(|value| *value) => break,
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _peer)) => {
                        let server = shared.clone();
                        tasks.spawn(async move {
                            let _ = tokio::time::timeout(
                                Duration::from_secs(5),
                                monitor_connection(stream, server),
                            )
                            .await;
                        });
                    }
                    Err(error) => {
                        eprintln!("[ERR] monitor accept error: {error}");
                        break;
                    }
                }
            }
        }
    }
    while tasks.join_next().await.is_some() {}
}

async fn monitor_connection(mut stream: TcpStream, shared: Arc<ServerShared>) {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 1024];
    loop {
        let read = match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(read) => read,
        };
        buffer.extend_from_slice(&chunk[..read]);
        if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
        if buffer.len() > 16 * 1024 {
            return;
        }
    }
    let Ok(text) = std::str::from_utf8(&buffer) else {
        return;
    };
    let first_line = text.split("\r\n").next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
    let query = parse_query(raw_query);
    if method != "GET" {
        let _ = write_http_response(&mut stream, 405, "Method Not Allowed", b"", false).await;
        return;
    }
    match path {
        "/healthz" => {
            count_http_request(&shared, "/healthz");
            let mut details = false;
            let mut invalid_boolean = None;
            for key in [
                "js-enabled",
                "js-enabled-only",
                "js-server-only",
                "js-meta-only",
                "leaf-remotes-connected",
                "operators-valid",
                "details",
            ] {
                if let Some(value) = query.get(key) {
                    match parse_go_bool(value) {
                        Some(parsed) => {
                            if key == "details" {
                                details = parsed;
                            }
                        }
                        None => {
                            invalid_boolean = Some((key, value));
                            break;
                        }
                    }
                }
            }
            if let Some((key, value)) = invalid_boolean {
                let message = format!(
                    "Error decoding boolean for '{key}': strconv.ParseBool: parsing \"{value}\": invalid syntax"
                );
                let _ =
                    write_http_response(&mut stream, 400, "Bad Request", message.as_bytes(), false)
                        .await;
                return;
            }
            let account = query.get("account").map(String::as_str).unwrap_or("");
            let stream_name = query.get("stream").map(String::as_str).unwrap_or("");
            let consumer = query.get("consumer").map(String::as_str).unwrap_or("");
            let bad_request = |message: &str| {
                if details {
                    serde_json::json!({
                        "status": "error",
                        "errors": [{"type": "BAD_REQUEST", "error": message}],
                    })
                } else {
                    serde_json::json!({"status": "error", "error": message})
                }
            };
            let failure = if !stream_name.is_empty() && account.is_empty() {
                Some((
                    400,
                    bad_request("\"account\" must not be empty when checking stream health"),
                ))
            } else if !consumer.is_empty() && stream_name.is_empty() {
                Some((
                    400,
                    bad_request("\"stream\" must not be empty when checking consumer health"),
                ))
            } else if shared.config.jetstream && !account.is_empty() && account != "$G" {
                let message = format!("JetStream account \"{account}\" not found");
                Some((
                    404,
                    if details {
                        serde_json::json!({
                            "status": "error",
                            "errors": [{
                                "type": "ACCOUNT", "account": account, "error": message,
                            }],
                        })
                    } else {
                        serde_json::json!({"status": "unavailable", "error": message})
                    },
                ))
            } else if shared.config.jetstream && !stream_name.is_empty() {
                let message =
                    format!("JetStream stream \"{stream_name}\" not found on account \"$G\"");
                Some((
                    404,
                    if details {
                        serde_json::json!({
                            "status": "error",
                            "errors": [{
                                "type": "STREAM", "account": "$G",
                                "stream": stream_name, "error": message,
                            }],
                        })
                    } else {
                        serde_json::json!({"status": "unavailable", "error": message})
                    },
                ))
            } else {
                None
            };
            let (status, reason, body) = if let Some((status, value)) = failure {
                (
                    status,
                    if status == 400 {
                        "Bad Request"
                    } else {
                        "Not Found"
                    },
                    serde_json::to_vec(&value).unwrap_or_default(),
                )
            } else {
                (
                    200,
                    "OK",
                    serde_json::json!({"status": "ok"}).to_string().into_bytes(),
                )
            };
            let _ = write_http_response(&mut stream, status, reason, &body, true).await;
        }
        "/varz" => {
            count_http_request(&shared, "/varz");
            let value = varz_json(&shared);
            let body = serde_json::to_vec_pretty(&value).unwrap_or_default();
            let _ = write_http_response(&mut stream, 200, "OK", &body, true).await;
        }
        "/connz" => match connz_json(&shared, &query) {
            Ok(value) => {
                count_http_request(&shared, "/connz");
                let body = serde_json::to_vec_pretty(&value).unwrap_or_default();
                let _ = write_http_response(&mut stream, 200, "OK", &body, true).await;
            }
            Err(message) => {
                let _ =
                    write_http_response(&mut stream, 400, "Bad Request", message.as_bytes(), false)
                        .await;
            }
        },
        "/subsz" => {
            // Upstream HandleSubsz increments its request counter before
            // decoding any query parameter, including requests that end in
            // 400/unsupported responses.
            count_http_request(&shared, "/subsz");
            match subsz_json(&shared, &query) {
                Ok(value) => {
                    let body = serde_json::to_vec_pretty(&value).unwrap_or_default();
                    let _ = write_http_response(&mut stream, 200, "OK", &body, true).await;
                }
                Err((status, message)) => {
                    let reason = if status == 501 {
                        "Not Implemented"
                    } else {
                        "Bad Request"
                    };
                    let _ =
                        write_http_response(&mut stream, status, reason, message.as_bytes(), false)
                            .await;
                }
            }
        }
        "/jsz" => {
            // Upstream HandleJsz increments the request counter before
            // decoding any query parameter, including requests that fail.
            count_http_request(&shared, "/jsz");
            match jsz_json(&shared, &query) {
                Ok(value) => {
                    let body = serde_json::to_vec_pretty(&value).unwrap_or_default();
                    let _ = write_http_response(&mut stream, 200, "OK", &body, true).await;
                }
                Err((status, message)) => {
                    let reason = if status == 501 {
                        "Not Implemented"
                    } else {
                        "Bad Request"
                    };
                    let _ =
                        write_http_response(&mut stream, status, reason, message.as_bytes(), false)
                            .await;
                }
            }
        }
        "/routez" => {
            count_http_request(&shared, "/routez");
            let value = serde_json::json!({
                "server_id": shared.server_id,
                "server_name": shared.server_name,
                "now": format_rfc3339(SystemTime::now()),
                "num_routes": 0,
                "routes": [],
            });
            let body = serde_json::to_vec_pretty(&value).unwrap_or_default();
            let _ = write_http_response(&mut stream, 200, "OK", &body, true).await;
        }
        "/gatewayz" => {
            count_http_request(&shared, "/gatewayz");
            let value = serde_json::json!({
                "server_id": shared.server_id,
                "now": format_rfc3339(SystemTime::now()),
                "outbound_gateways": {},
                "inbound_gateways": {},
            });
            let body = serde_json::to_vec_pretty(&value).unwrap_or_default();
            let _ = write_http_response(&mut stream, 200, "OK", &body, true).await;
        }
        "/leafz" => {
            count_http_request(&shared, "/leafz");
            let value = serde_json::json!({
                "server_id": shared.server_id,
                "now": format_rfc3339(SystemTime::now()),
                "leafnodes": 0,
                "leafs": [],
            });
            let body = serde_json::to_vec_pretty(&value).unwrap_or_default();
            let _ = write_http_response(&mut stream, 200, "OK", &body, true).await;
        }
        "/accountz" => {
            count_http_request(&shared, "/accountz");
            if let Some(account) = query
                .get("acc")
                .map(String::as_str)
                .filter(|value| !value.is_empty())
            {
                if account != "$G" && account != "$SYS" {
                    let message = format!("Account {account} does not exist");
                    let _ = write_http_response(
                        &mut stream,
                        400,
                        "Bad Request",
                        message.as_bytes(),
                        false,
                    )
                    .await;
                } else if account == "$G"
                    && !(shared.config.jetstream && lock_state(&shared.state).js_api_activity)
                {
                    // Service-import subscriptions are always present; the
                    // live account sublist tracks client subscriptions,
                    // cache contents and match/hit/removal counters from the
                    // first PUB onward. `stats()` mirrors upstream
                    // `AccountInfo.Sublist = a.sl.Stats()`.
                    let (client_connections, stats) = {
                        let state = lock_state(&shared.state);
                        (state.clients.len(), state.sublist.stats())
                    };
                    let mut imports = serde_json::json!([
                        {
                            "subject": "$SYS.REQ.ACCOUNT.$G.STATZ", "account": "$SYS",
                            "to": "$SYS.REQ.ACCOUNT.PING.STATZ", "local_subject": "$SYS.REQ.ACCOUNT.PING.STATZ",
                            "type": "service", "invalid": false, "share": false, "tracking": false,
                        },
                        {
                            "subject": "$SYS.REQ.USER.$G.INFO", "account": "$SYS",
                            "to": "$SYS.REQ.USER.INFO", "local_subject": "$SYS.REQ.USER.INFO",
                            "type": "service", "invalid": false, "share": true, "tracking": false,
                        },
                        {
                            "subject": "$SYS.REQ.ACCOUNT.$G.CONNZ", "account": "$SYS",
                            "to": "$SYS.REQ.ACCOUNT.PING.CONNZ", "local_subject": "$SYS.REQ.ACCOUNT.PING.CONNZ",
                            "type": "service", "invalid": false, "share": false, "tracking": false,
                        },
                        {
                            "subject": "$SYS.REQ.ACCOUNT.$G.CONNZ", "account": "$SYS",
                            "to": "$SYS.REQ.SERVER.PING.CONNZ", "local_subject": "$SYS.REQ.SERVER.PING.CONNZ",
                            "type": "service", "invalid": false, "share": false, "tracking": false,
                        }
                    ]);
                    if shared.config.jetstream {
                        imports
                            .as_array_mut()
                            .expect("imports JSON is an array")
                            .push(serde_json::json!({
                                "subject": "$JS.API.>", "account": "$SYS",
                                "to": "$JS.API.>", "local_subject": "$JS.API.>",
                                "type": "service", "invalid": false, "share": true, "tracking": false,
                            }));
                    }
                    let value = serde_json::json!({
                        "server_id": shared.server_id,
                        "now": format_rfc3339(SystemTime::now()),
                        "system_account": "$SYS",
                        "account_detail": {
                            "account_name": "$G",
                            "update_time": format_rfc3339(shared.start_wall),
                            "expired": false,
                            "complete": true,
                            "jetstream_enabled": shared.config.jetstream,
                            "leafnode_connections": 0,
                            "client_connections": client_connections,
                            "subscriptions": stats.num_subscriptions,
                            "imports": imports,
                            "name_tag": "$G",
                            "sublist_stats": sublist_stats_json(&stats),
                        },
                    });
                    let body = serde_json::to_vec_pretty(&value).unwrap_or_default();
                    let _ = write_http_response(&mut stream, 200, "OK", &body, true).await;
                } else if account == "$SYS" {
                    let allowed = {
                        let state = lock_state(&shared.state);
                        !shared.config.jetstream && state.clients.is_empty()
                    };
                    if allowed {
                        let stats = idle_sys_sublist_stats();
                        let exports = serde_json::json!([
                            {"subject": "$SYS.REQ.ACCOUNT.*.CONNZ", "type": "service", "response_type": "Streamed"},
                            {"subject": "$SYS.REQ.ACCOUNT.*.STATZ", "type": "service", "response_type": "Streamed"},
                            {"subject": "$SYS.DEBUG.SUBSCRIBERS", "type": "service", "response_type": "Singleton"},
                            {"subject": "$SYS.REQ.USER.*.INFO", "type": "service", "response_type": "Singleton"}
                        ]);
                        let value = serde_json::json!({
                            "server_id": shared.server_id,
                            "now": format_rfc3339(SystemTime::now()),
                            "system_account": "$SYS",
                            "account_detail": {
                                "account_name": "$SYS",
                                "update_time": format_rfc3339(shared.start_wall),
                                "is_system": true,
                                "expired": false,
                                "complete": true,
                                "jetstream_enabled": false,
                                "leafnode_connections": 0,
                                "client_connections": 0,
                                "subscriptions": stats.num_subscriptions,
                                "exports": exports,
                                "imports": [{
                                    "subject": "$SYS.REQ.USER.$SYS.INFO", "account": "$SYS",
                                    "to": "$SYS.REQ.USER.INFO", "local_subject": "$SYS.REQ.USER.INFO",
                                    "type": "service", "invalid": false, "share": true, "tracking": false
                                }],
                                "name_tag": "$SYS",
                                "sublist_stats": sublist_stats_json(&stats),
                            }
                        });
                        let body = serde_json::to_vec_pretty(&value).unwrap_or_default();
                        let _ = write_http_response(&mut stream, 200, "OK", &body, true).await;
                    } else {
                        let _ = write_http_response(
                            &mut stream,
                            501,
                            "Not Implemented",
                            b"account detail is not supported",
                            false,
                        )
                        .await;
                    }
                } else {
                    let _ = write_http_response(
                        &mut stream,
                        501,
                        "Not Implemented",
                        b"account detail is not supported",
                        false,
                    )
                    .await;
                }
            } else {
                let value = serde_json::json!({
                    "server_id": shared.server_id,
                    "now": format_rfc3339(SystemTime::now()),
                    "system_account": "$SYS",
                    "accounts": ["$SYS", "$G"],
                });
                let body = serde_json::to_vec_pretty(&value).unwrap_or_default();
                let _ = write_http_response(&mut stream, 200, "OK", &body, true).await;
            }
        }
        _ => {
            let _ = write_http_response(
                &mut stream,
                404,
                "Not Found",
                b"404 page not found\n",
                false,
            )
            .await;
        }
    }
}

async fn write_http_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    body: &[u8],
    json: bool,
) -> io::Result<()> {
    let content_type = if json {
        "application/json"
    } else {
        "text/plain; charset=utf-8"
    };
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nAccess-Control-Allow-Origin: *\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await
}

fn count_http_request(shared: &ServerShared, path: &str) {
    let mut stats = shared
        .http_req_stats
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *stats.entry(path.to_owned()).or_insert(0) += 1;
}

fn parse_go_bool(value: &str) -> Option<bool> {
    match value {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}

fn parse_query(raw: &str) -> HashMap<String, String> {
    let mut result = HashMap::new();
    for pair in raw.split('&').filter(|value| !value.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        result.insert(percent_decode(key), percent_decode(value));
    }
    result
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut result = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                result.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < bytes.len() => {
                let high = (bytes[index + 1] as char).to_digit(16);
                let low = (bytes[index + 2] as char).to_digit(16);
                if let (Some(high), Some(low)) = (high, low) {
                    result.push((high * 16 + low) as u8);
                    index += 3;
                } else {
                    result.push(bytes[index]);
                    index += 1;
                }
            }
            byte => {
                result.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&result).into_owned()
}

fn decode_query_bool(query: &HashMap<String, String>, key: &str) -> Result<bool, String> {
    let Some(value) = query.get(key) else {
        return Ok(false);
    };
    if value.is_empty() {
        // `decodeBool` in monitor.go treats a missing and an empty `?key=`
        // value identically as false.
        return Ok(false);
    }
    match value.as_str() {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Ok(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Ok(false),
        _ => Err(format!(
            "Error decoding boolean for '{key}': strconv.ParseBool: parsing \"{value}\": invalid syntax"
        )),
    }
}

fn decode_query_i64(query: &HashMap<String, String>, key: &str) -> Result<i64, String> {
    match query.get(key) {
        None => Ok(0),
        Some(value) if value.is_empty() => Ok(0),
        Some(value) => value.parse::<i64>().map_err(|error| {
            let reason = match error.kind() {
                std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => {
                    "value out of range"
                }
                _ => "invalid syntax",
            };
            format!("Error decoding int for '{key}': strconv.Atoi: parsing \"{value}\": {reason}")
        }),
    }
}

fn format_rfc3339(value: SystemTime) -> String {
    time::OffsetDateTime::from(value)
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default()
}

/// Go's `encoding/json` renders a float64 with its shortest representation and
/// no fractional part for integral values (`1.0` becomes `1`). serde_json
/// keeps the float variant for integral f64, so normalize finite integral
/// stats to JSON integers to keep the monitoring wire shape identical.
fn json_number_like_go(value: f64) -> Value {
    if value.is_finite() && value >= 0.0 && value.fract() == 0.0 && value <= u64::MAX as f64 {
        Value::from(value as u64)
    } else {
        serde_json::Number::from_f64(value)
            .map(Value::Number)
            .unwrap_or_else(|| Value::from(0))
    }
}

fn format_duration_seconds(duration: Duration) -> String {
    let total = duration.as_secs();
    if total < 60 {
        return format!("{total}s");
    }
    let minutes = total / 60;
    let seconds = total % 60;
    if minutes < 60 {
        return format!("{minutes}m{seconds}s");
    }
    let hours = minutes / 60;
    let minutes = minutes % 60;
    format!("{hours}h{minutes}m{seconds}s")
}

fn format_go_decimal(nanos: u64, unit_nanos: u64, digits: usize, unit: &str) -> String {
    let whole = nanos / unit_nanos;
    let remainder = nanos % unit_nanos;
    if remainder == 0 {
        return format!("{whole}{unit}");
    }
    let fraction = format!("{remainder:0digits$}");
    format!("{whole}.{}{unit}", fraction.trim_end_matches('0'))
}

/// Go `time.Duration.String` formatting for Connz RTT strings.
fn format_go_duration(nanos: u64) -> String {
    if nanos == 0 {
        return "0s".to_owned();
    }
    if nanos < 1_000 {
        return format!("{nanos}ns");
    }
    if nanos < 1_000_000 {
        return format_go_decimal(nanos, 1_000, 3, "µs");
    }
    if nanos < 1_000_000_000 {
        return format_go_decimal(nanos, 1_000_000, 6, "ms");
    }
    let total_seconds = nanos / 1_000_000_000;
    let fraction = nanos % 1_000_000_000;
    let fraction_text = format!("{fraction:09}");
    let fraction_text = fraction_text.trim_end_matches('0');
    let seconds_with_fraction = if fraction == 0 {
        total_seconds.to_string()
    } else {
        format!("{total_seconds}.{fraction_text}")
    };
    if total_seconds < 60 {
        return format!("{seconds_with_fraction}s");
    }
    let total_minutes = total_seconds / 60;
    let seconds = total_seconds % 60;
    let seconds_text = if fraction == 0 {
        seconds.to_string()
    } else {
        format!("{seconds}.{fraction_text}")
    };
    if total_minutes < 60 {
        return format!("{total_minutes}m{seconds_text}s");
    }
    let hours = total_minutes / 60;
    let minutes = total_minutes % 60;
    format!("{hours}h{minutes}m{seconds_text}s")
}

fn slow_consumer_max_pending_notice(max_pending: i64) -> String {
    format!("Slow Consumer Detected: MaxPending of {max_pending} Exceeded")
}

fn slow_consumer_timeout_notice(
    already_slow: bool,
    write_deadline: Duration,
    chunks: usize,
    attempted: usize,
) -> String {
    let state = if already_slow { "State" } else { "Detected" };
    let deadline = format_go_duration(write_deadline.as_nanos().min(u128::from(u64::MAX)) as u64);
    format!(
        "Slow Consumer {state}: WriteDeadline of {deadline} exceeded with {chunks} chunks of {attempted} total bytes."
    )
}

fn slow_consumer_recovered_notice(elapsed: Duration, chunks: usize, attempted: usize) -> String {
    format!(
        "Slow Consumer Recovered: Flush took {:.3}s with {chunks} chunks of {attempted} total bytes.",
        elapsed.as_secs_f64()
    )
}

/// JSON projection of upstream `WebsocketOptsVarz`. Go's `omitempty` leaves
/// the top-level `websocket` object present even when no listener is
/// configured, so the projector returns `{}` in that case.
fn websocket_varz_json(shared: &ServerShared) -> Value {
    let mut value = serde_json::Map::new();
    let Some(websocket) = shared.config.websocket.as_ref() else {
        return Value::Object(value);
    };
    value.insert("host".to_owned(), Value::String(websocket.host.to_string()));
    let port = match websocket.port {
        -1 => shared
            .websocket_addr
            .map(|addr| i64::from(addr.port()))
            .unwrap_or(0),
        port => port,
    };
    if port != 0 {
        value.insert("port".to_owned(), serde_json::json!(port));
    }
    if let Some(advertise) = websocket
        .advertise
        .as_deref()
        .filter(|value| !value.is_empty())
    {
        value.insert("advertise".to_owned(), Value::String(advertise.to_owned()));
    }
    if let Some(no_auth_user) = websocket
        .no_auth_user
        .as_deref()
        .filter(|user| !user.is_empty())
    {
        value.insert(
            "no_auth_user".to_owned(),
            Value::String(no_auth_user.to_owned()),
        );
    }
    if let Some(jwt_cookie) = websocket
        .jwt_cookie
        .as_deref()
        .filter(|cookie| !cookie.is_empty())
    {
        value.insert(
            "jwt_cookie".to_owned(),
            Value::String(jwt_cookie.to_owned()),
        );
    }
    if !websocket.handshake_timeout.is_zero() {
        value.insert(
            "handshake_timeout".to_owned(),
            serde_json::json!(websocket.handshake_timeout.as_nanos() as u64),
        );
    }
    if let Some(auth_timeout) = websocket.auth_timeout.filter(|timeout| !timeout.is_zero()) {
        value.insert(
            "auth_timeout".to_owned(),
            json_number_like_go(auth_timeout.as_secs_f64()),
        );
    }
    if websocket.no_tls {
        value.insert("no_tls".to_owned(), Value::Bool(true));
    }
    if websocket.tls.as_ref().is_some_and(|tls| tls.map) {
        value.insert("tls_map".to_owned(), Value::Bool(true));
    }
    if let Some(tls) = websocket.tls.as_ref() {
        if !tls.pinned_certs.is_empty() {
            value.insert(
                "tls_pinned_certs".to_owned(),
                serde_json::json!(tls.pinned_certs),
            );
        }
    }
    if websocket.same_origin {
        value.insert("same_origin".to_owned(), Value::Bool(true));
    }
    if !websocket.allowed_origins.is_empty() {
        value.insert(
            "allowed_origins".to_owned(),
            serde_json::json!(websocket.allowed_origins),
        );
    }
    if websocket.compression {
        value.insert("compression".to_owned(), Value::Bool(true));
    }
    Value::Object(value)
}

#[cfg(windows)]
fn total_physical_memory_bytes() -> u64 {
    #[repr(C)]
    struct MemoryStatusEx {
        length: u32,
        memory_load: u32,
        total_phys: u64,
        avail_phys: u64,
        total_page_file: u64,
        avail_page_file: u64,
        total_virtual: u64,
        avail_virtual: u64,
        avail_extended_virtual: u64,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        #[link_name = "GlobalMemoryStatusEx"]
        fn global_memory_status_ex(buffer: *mut MemoryStatusEx) -> i32;
    }
    let mut status = MemoryStatusEx {
        length: std::mem::size_of::<MemoryStatusEx>() as u32,
        memory_load: 0,
        total_phys: 0,
        avail_phys: 0,
        total_page_file: 0,
        avail_page_file: 0,
        total_virtual: 0,
        avail_virtual: 0,
        avail_extended_virtual: 0,
    };
    // SAFETY: status is a valid, correctly sized MEMORYSTATUSEX buffer.
    let ok = unsafe { global_memory_status_ex(&mut status) };
    if ok != 0 { status.total_phys } else { 0 }
}

#[cfg(not(windows))]
fn total_physical_memory_bytes() -> u64 {
    0
}

fn default_jetstream_max_memory() -> u64 {
    let physical = total_physical_memory_bytes();
    if physical > 0 {
        physical / 4 * 3
    } else {
        // Upstream `JetStreamMaxMemDefault` when system memory is unknown.
        256 * 1024 * 1024
    }
}

fn jetstream_limits_json(config: &ServerConfig) -> Value {
    let default_max_consumers = if config.jetstream_default_max_consumers == 0 {
        1000
    } else {
        config.jetstream_default_max_consumers
    };
    let mut limits = serde_json::json!({});
    if default_max_consumers != 0 {
        limits["default_max_consumers"] = serde_json::json!(default_max_consumers);
    }
    if config.jetstream_max_request_batch != 0 {
        limits["max_request_batch"] = serde_json::json!(config.jetstream_max_request_batch);
    }
    if config.jetstream_max_ack_pending != 0 {
        limits["max_ack_pending"] = serde_json::json!(config.jetstream_max_ack_pending);
    }
    if config.jetstream_max_ha_assets != 0 {
        limits["max_ha_assets"] = serde_json::json!(config.jetstream_max_ha_assets);
    }
    if !config.jetstream_max_duplicate_window.is_zero() {
        limits["max_duplicate_window"] =
            serde_json::json!(config.jetstream_max_duplicate_window.as_nanos() as u64);
    }
    if config.jetstream_max_batch_inflight_per_stream != 0 {
        limits["max_batch_inflight_per_stream"] =
            serde_json::json!(config.jetstream_max_batch_inflight_per_stream);
    }
    if config.jetstream_max_batch_inflight_total != 0 {
        limits["max_batch_inflight_total"] =
            serde_json::json!(config.jetstream_max_batch_inflight_total);
    }
    if config.jetstream_max_batch_size != 0 {
        limits["max_batch_size"] = serde_json::json!(config.jetstream_max_batch_size);
    }
    if !config.jetstream_max_batch_timeout.is_zero() {
        limits["max_batch_timeout"] =
            serde_json::json!(config.jetstream_max_batch_timeout.as_nanos() as u64);
    }
    limits
}

fn js_storage_bytes(streams: &HashMap<String, JsStream>) -> (u64, u64) {
    let mut memory = 0u64;
    let mut storage = 0u64;
    for stream in streams.values() {
        let storage_type = stream
            .config
            .get("storage")
            .and_then(Value::as_str)
            .unwrap_or("memory");
        let bytes: u64 = stream
            .messages
            .values()
            .map(|message| {
                js_storage_record_size(
                    storage_type,
                    &message.subject,
                    message.headers.as_deref(),
                    &message.data,
                )
            })
            .sum();
        if storage_type == "file" {
            storage = storage.saturating_add(bytes);
        } else {
            memory = memory.saturating_add(bytes);
        }
    }
    (memory, storage)
}

/// `/varz.jetstream` projection for an enabled, standalone, in-memory subset.
///
/// Upstream `HandleVarz` calls `updateJszVarz` on every request; `Config` is
/// copied only when the cached varz object is created (the first `/varz`).
/// `Stats` and `Limits` are refreshed each time. This candidate has no cached
/// varz object, and configuration reload is not modeled, so the config fields
/// project the startup values.
fn jetstream_varz_json(config: &ServerConfig, state: &State) -> Value {
    let store_dir = config
        .store_dir
        .clone()
        .unwrap_or_else(|| std::env::temp_dir().join("nats"));
    let store_path = store_dir.join("jetstream").to_string_lossy().into_owned();
    let max_memory = match config.jetstream_max_memory {
        Some(value) if value >= 0 => value as u64,
        _ => default_jetstream_max_memory(),
    };
    let max_storage = match config.jetstream_max_storage {
        Some(value) if value >= 0 => value as u64,
        _ => 1_099_511_627_776u64,
    };
    let mut jetstream_config = serde_json::json!({
        "max_memory": max_memory,
        "max_storage": max_storage,
        "store_dir": store_path,
    });
    if !config.jetstream_sync_interval.is_zero() {
        jetstream_config["sync_interval"] =
            serde_json::json!(config.jetstream_sync_interval.as_nanos() as u64);
    }
    if config.jetstream_sync_always {
        jetstream_config["sync_always"] = Value::Bool(true);
    }
    if matches!(config.jetstream_max_memory, Some(value) if value > 0)
        && matches!(config.jetstream_max_storage, Some(value) if value > 0)
    {
        jetstream_config["compress_ok"] = Value::Bool(true);
    }
    if !config.jetstream_domain.is_empty() {
        jetstream_config["domain"] = serde_json::json!(config.jetstream_domain);
    }
    if config.jetstream_strict {
        jetstream_config["strict"] = Value::Bool(true);
    }
    let (memory_bytes, storage_bytes) = js_storage_bytes(&state.js_streams);
    let (reserved_memory, reserved_storage) = js_reserved_bytes(&state.js_streams);
    serde_json::json!({
        "config": jetstream_config,
        "stats": {
            "memory": memory_bytes,
            "storage": storage_bytes,
            "reserved_memory": reserved_memory,
            "reserved_storage": reserved_storage,
            "accounts": 1,
            "ha_assets": 0,
            "api": {
                "level": 5,
                "total": state.js_api_total,
                "errors": state.js_api_errors,
            },
        },
        "limits": jetstream_limits_json(config),
    })
}

fn varz_json(shared: &ServerShared) -> Value {
    let state = lock_state(&shared.state);
    let config = &shared.config;
    let now = SystemTime::now();
    let uptime = now.duration_since(shared.start_wall).unwrap_or_default();
    let parallel = std::thread::available_parallelism()
        .map(|value| value.get())
        .unwrap_or(1);
    let req_stats = shared
        .http_req_stats
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    let mut value = Value::Object(serde_json::Map::new());
    value["server_id"] = serde_json::json!(shared.server_id);
    value["server_name"] = serde_json::json!(shared.server_name);
    value["version"] = serde_json::json!(TARGET_NATS_VERSION);
    value["git_commit"] = serde_json::json!(TARGET_NATS_GIT_COMMIT);
    value["go"] = serde_json::json!(TARGET_NATS_GO_VERSION);
    value["proto"] = serde_json::json!(1);
    value["host"] = serde_json::json!(shared.host);
    value["port"] = serde_json::json!(shared.port);
    value["max_connections"] = serde_json::json!(config.max_connections);
    value["ping_interval"] = serde_json::json!(config.ping_interval.as_nanos() as u64);
    value["ping_max"] = serde_json::json!(config.max_pings_out);
    value["http_host"] = serde_json::json!(shared.host);
    value["http_port"] =
        serde_json::json!(shared.monitor_addr.map(|addr| addr.port()).unwrap_or(0));
    value["http_base_path"] = serde_json::json!("");
    value["https_port"] = serde_json::json!(0);
    value["auth_timeout"] = json_number_like_go(config.auth_timeout.as_secs_f64());
    value["max_control_line"] = serde_json::json!(config.max_control_line);
    value["max_connect_line"] = serde_json::json!(config.max_connect_line);
    value["max_payload"] = serde_json::json!(config.max_payload);
    value["max_pending"] = serde_json::json!(config.max_pending);
    value["websocket"] = websocket_varz_json(shared);
    value["cluster"] = serde_json::json!({});
    value["gateway"] = serde_json::json!({});
    value["leaf"] = serde_json::json!({});
    value["mqtt"] = serde_json::json!({});
    value["jetstream"] = if config.jetstream {
        jetstream_varz_json(config, &state)
    } else {
        serde_json::json!({})
    };
    value["tls_timeout"] = json_number_like_go(2.0);
    value["write_deadline"] = serde_json::json!(config.write_deadline.as_nanos() as u64);
    if let Some(policy) = config.write_timeout.varz_name() {
        value["write_timeout"] = serde_json::json!(policy);
    }
    value["start"] = serde_json::json!(format_rfc3339(shared.start_wall));
    value["now"] = serde_json::json!(format_rfc3339(now));
    value["uptime"] = serde_json::json!(format_duration_seconds(uptime));
    value["mem"] = serde_json::json!(0);
    value["cores"] = serde_json::json!(parallel);
    value["gomaxprocs"] = serde_json::json!(parallel);
    value["cpu"] = json_number_like_go(0.0);
    value["connections"] = serde_json::json!(state.clients.len());
    value["total_connections"] = serde_json::json!(state.total_connections);
    value["routes"] = serde_json::json!(0);
    value["remotes"] = serde_json::json!(0);
    value["leafnodes"] = serde_json::json!(0);
    value["in_msgs"] = serde_json::json!(state.stats.in_msgs);
    value["in_bytes"] = serde_json::json!(state.stats.in_bytes);
    value["in_client_msgs"] = serde_json::json!(state.stats.in_client_msgs);
    value["in_client_bytes"] = serde_json::json!(state.stats.in_client_bytes);
    value["out_msgs"] = serde_json::json!(state.stats.out_msgs);
    value["out_bytes"] = serde_json::json!(state.stats.out_bytes);
    value["out_client_msgs"] = serde_json::json!(state.stats.out_client_msgs);
    value["out_client_bytes"] = serde_json::json!(state.stats.out_client_bytes);
    value["slow_consumers"] = serde_json::json!(shared.slow_consumers.load(Ordering::Relaxed));
    value["slow_consumer_stats"] = serde_json::json!({
        "clients": shared.slow_consumer_clients.load(Ordering::Relaxed),
        "routes": 0,
        "gateways": 0,
        "leafs": 0,
    });
    value["stale_connections"] =
        serde_json::json!(shared.stale_connections.load(Ordering::Relaxed));
    value["stale_connection_stats"] = serde_json::json!({
        "clients": shared.stale_connection_clients.load(Ordering::Relaxed),
        "routes": 0,
        "gateways": 0,
        "leafs": 0,
    });
    value["stalled_clients"] = serde_json::json!(shared.stalled_clients.load(Ordering::Relaxed));
    value["subscriptions"] = serde_json::json!(state.subs.len());
    value["http_req_stats"] = serde_json::json!(req_stats);
    value["config_load_time"] = serde_json::json!(format_rfc3339(shared.start_wall));
    value["config_digest"] = serde_json::json!(config.config_digest);
    let mut feature_flags = serde_json::json!({
        "js_ack_fc_v2": false,
        "js_api_reply_v2": false,
        "js_raft_delete_range": true,
        "js_snapshot_sources": false,
    });
    if let Some(flags) = feature_flags.as_object_mut() {
        for (name, enabled) in &config.feature_flags {
            if let Some(value) = flags.get_mut(name) {
                *value = Value::Bool(*enabled);
            }
        }
    }
    value["feature_flags"] = feature_flags;
    value["key_algorithms"] = serde_json::json!(["ed25519"]);
    value["system_account"] = serde_json::json!("$SYS");
    value["disk_io_wait_stats"] = serde_json::json!({
        "waiters": 0,
        "waits": 0,
        "wait_time": 0,
        "max_wait_time": 0,
    });
    if config.auth_required() {
        value["auth_required"] = Value::Bool(true);
    }
    if shared.tls.is_some() && !shared.config.allow_non_tls {
        value["tls_required"] = Value::Bool(true);
    }
    if shared.tls.as_ref().is_some_and(|tls| tls.verify_client) {
        value["tls_verify"] = Value::Bool(true);
    }
    if let Some(limit) = config.max_subscriptions {
        if limit > 0 {
            value["max_subscriptions"] = serde_json::json!(limit);
        }
    }
    value
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConnzStateFilter {
    Open,
    Closed,
    Any,
}

fn decode_connz_state(query: &HashMap<String, String>) -> Result<ConnzStateFilter, String> {
    let raw = query.get("state").map(String::as_str).unwrap_or("");
    match raw.to_ascii_lowercase().as_str() {
        "" | "open" => Ok(ConnzStateFilter::Open),
        "closed" => Ok(ConnzStateFilter::Closed),
        "any" | "all" => Ok(ConnzStateFilter::Any),
        _ => Err(format!("Error decoding state for {raw}")),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConnzSubsMode {
    None,
    List,
    Detail,
}

fn decode_connz_subs(query: &HashMap<String, String>) -> Result<ConnzSubsMode, String> {
    let raw = query.get("subs").map(String::as_str).unwrap_or("");
    if raw.eq_ignore_ascii_case("detail") {
        return Ok(ConnzSubsMode::Detail);
    }
    Ok(if decode_query_bool(query, "subs")? {
        ConnzSubsMode::List
    } else {
        ConnzSubsMode::None
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConnzSort {
    Cid,
    Start,
    Subs,
    Pending,
    MsgsTo,
    MsgsFrom,
    BytesTo,
    BytesFrom,
    Last,
    Idle,
    Uptime,
    Stop,
    Reason,
    Rtt,
}

fn decode_connz_sort(query: &HashMap<String, String>) -> Result<ConnzSort, String> {
    let raw = query.get("sort").map(String::as_str).unwrap_or("");
    match raw {
        "" | "cid" => Ok(ConnzSort::Cid),
        "start" => Ok(ConnzSort::Start),
        "subs" => Ok(ConnzSort::Subs),
        "pending" => Ok(ConnzSort::Pending),
        "msgs_to" => Ok(ConnzSort::MsgsTo),
        "msgs_from" => Ok(ConnzSort::MsgsFrom),
        "bytes_to" => Ok(ConnzSort::BytesTo),
        "bytes_from" => Ok(ConnzSort::BytesFrom),
        "last" => Ok(ConnzSort::Last),
        "idle" => Ok(ConnzSort::Idle),
        "uptime" => Ok(ConnzSort::Uptime),
        "stop" => Ok(ConnzSort::Stop),
        "reason" => Ok(ConnzSort::Reason),
        "rtt" => Ok(ConnzSort::Rtt),
        _ => Err(format!("invalid sorting option: {raw}")),
    }
}

struct ConnzEntry {
    cid: u64,
    value: Value,
    user: Option<String>,
    account: Option<&'static str>,
    /// MQTT client id. No MQTT listener is implemented yet, so current
    /// CLIENT records are always `None`; the `/connz` filter still follows
    /// upstream by treating a non-empty id as matching no connection.
    mqtt_client: Option<String>,
    subscriptions: usize,
    pending_bytes: u64,
    in_msgs: u64,
    out_msgs: u64,
    in_bytes: u64,
    out_bytes: u64,
    last_activity: SystemTime,
    uptime: Duration,
    idle: Duration,
    stop: Option<SystemTime>,
    reason: Option<&'static str>,
    rtt_nanos: u64,
}

fn connz_subscription_detail(snapshot: &ClientSubscriptionSnapshot, display_cid: u64) -> Value {
    let mut detail = serde_json::json!({
        "subject": snapshot.subject.clone(),
        "sid": snapshot.sid.clone(),
        "msgs": snapshot.delivered,
        "cid": display_cid,
    });
    if let Some(queue) = snapshot.queue.as_deref().filter(|value| !value.is_empty()) {
        detail["qgroup"] = Value::String(queue.to_owned());
    }
    if snapshot.max > 0 {
        detail["max"] = serde_json::json!(snapshot.max);
    }
    detail
}

fn connz_add_subscriptions(
    info: &mut Value,
    mode: ConnzSubsMode,
    display_cid: u64,
    subscriptions: &[ClientSubscriptionSnapshot],
) {
    if mode == ConnzSubsMode::None || subscriptions.is_empty() {
        return;
    }
    match mode {
        ConnzSubsMode::None => {}
        ConnzSubsMode::List => {
            let list: Vec<String> = subscriptions
                .iter()
                .map(|subscription| subscription.subject.clone())
                .collect();
            info["subscriptions_list"] = serde_json::json!(list);
        }
        ConnzSubsMode::Detail => {
            let list: Vec<Value> = subscriptions
                .iter()
                .map(|subscription| connz_subscription_detail(subscription, display_cid))
                .collect();
            info["subscriptions_list_detail"] = serde_json::json!(list);
        }
    }
}

fn connz_add_tls_fields(info: &mut Value, tls: Option<&TlsConnInfo>, auth: bool) {
    let Some(tls) = tls else {
        return;
    };
    info["tls_version"] = Value::String(tls.version.clone());
    info["tls_cipher_suite"] = Value::String(tls.cipher.clone());
    if tls.tls_first {
        info["tls_first"] = Value::Bool(true);
    }
    if !auth || tls.peer_certificates.is_empty() {
        return;
    }
    let certificates: Vec<Value> = tls
        .peer_certificates
        .iter()
        .filter_map(|certificate| {
            tls_peer_cert_info(certificate).map(|info| {
                serde_json::json!({
                    "subject": info.subject,
                    "spki_sha256": info.spki_sha256,
                    "cert_sha256": info.cert_sha256,
                })
            })
        })
        .collect();
    if !certificates.is_empty() {
        info["tls_peer_certs"] = Value::Array(certificates);
    }
}

fn connz_open_entry(
    state: &State,
    record: &ClientRecord,
    now_instant: tokio::time::Instant,
    authorized_user: bool,
    subscriptions_mode: ConnzSubsMode,
) -> ConnzEntry {
    let client = &record.shared;
    let cid = display_client_cid(client.id);
    let last_in = *client
        .last_in
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let last_wall = client.start_wall + last_in.saturating_duration_since(client.start_instant);
    let meta = client
        .meta
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    let in_msgs = client.in_msgs.load(Ordering::Relaxed);
    let out_msgs = client.out_msgs.load(Ordering::Relaxed);
    let in_bytes = client.in_bytes.load(Ordering::Relaxed);
    let out_bytes = client.out_bytes.load(Ordering::Relaxed);
    let pending_bytes = client.pending_bytes.load(Ordering::Relaxed);
    let rtt_nanos = client.rtt_nanos.load(Ordering::Relaxed);
    let stalls = client.stalls.load(Ordering::Relaxed);
    let subscriptions = client_subscription_snapshots(state, client.id);
    let user = client.raw_auth_user();
    let tls_info = client.tls_info();
    let uptime = now_instant.saturating_duration_since(client.start_instant);
    let idle = now_instant.saturating_duration_since(last_in);
    let mut info = serde_json::json!({
        "cid": cid,
        "kind": "Client",
        "type": if client.is_websocket { "websocket" } else { "nats" },
        "ip": client.peer.ip().to_string(),
        "port": client.peer.port(),
        "start": format_rfc3339(client.start_wall),
        "rtt": format_go_duration(rtt_nanos),
        "last_activity": format_rfc3339(last_wall),
        "uptime": format_duration_seconds(uptime),
        "idle": format_duration_seconds(idle),
        "pending_bytes": pending_bytes,
        "in_msgs": in_msgs,
        "out_msgs": out_msgs,
        "in_bytes": in_bytes,
        "out_bytes": out_bytes,
        "subscriptions": subscriptions.len(),
    });
    if let Some(name) = meta.name.filter(|value| !value.is_empty()) {
        info["name"] = Value::String(name);
    }
    if let Some(lang) = meta.lang.filter(|value| !value.is_empty()) {
        info["lang"] = Value::String(lang);
    }
    if let Some(version) = meta.version.filter(|value| !value.is_empty()) {
        info["version"] = Value::String(version);
    }
    if stalls > 0 {
        info["stalls"] = serde_json::json!(stalls);
    }
    if authorized_user {
        if let Some(user) = user.as_deref() {
            info["authorized_user"] = Value::String(user.to_owned());
        }
        // Upstream fills `NameTag` from the account's name tag, falling back
        // to its name. All current nats-rs clients are in the global `$G`
        // account, whose name tag is the account name.
        info["name_tag"] = Value::String("$G".to_owned());
    }
    connz_add_subscriptions(&mut info, subscriptions_mode, cid, &subscriptions);
    connz_add_tls_fields(&mut info, tls_info.as_ref(), authorized_user);
    ConnzEntry {
        cid: client.id,
        value: info,
        user,
        account: Some("$G"),
        mqtt_client: None,
        subscriptions: subscriptions.len(),
        pending_bytes,
        in_msgs,
        out_msgs,
        in_bytes,
        out_bytes,
        last_activity: last_wall,
        uptime,
        idle,
        stop: None,
        reason: None,
        rtt_nanos,
    }
}

fn connz_closed_entry(
    record: &ClosedClientRecord,
    now: SystemTime,
    authorized_user: bool,
    subscriptions_mode: ConnzSubsMode,
) -> ConnzEntry {
    let cid = display_client_cid(record.cid);
    let mut info = serde_json::json!({
        "cid": cid,
        "kind": "Client",
        "type": if record.is_websocket { "websocket" } else { "nats" },
        "ip": record.ip,
        "port": record.port,
        "start": format_rfc3339(record.start_wall),
        "last_activity": format_rfc3339(record.last_activity_wall),
        "stop": format_rfc3339(record.stop_wall),
        "reason": record.reason,
        "uptime": format_duration_seconds(record.uptime),
        "idle": format_duration_seconds(record.idle),
        "pending_bytes": record.pending_bytes,
        "in_msgs": record.in_msgs,
        "out_msgs": record.out_msgs,
        "in_bytes": record.in_bytes,
        "out_bytes": record.out_bytes,
        "subscriptions": record.subscriptions.len(),
        "rtt": format_go_duration(record.rtt_nanos),
    });
    if let Some(name) = record.name.as_deref() {
        info["name"] = Value::String(name.to_owned());
    }
    if let Some(lang) = record.lang.as_deref() {
        info["lang"] = Value::String(lang.to_owned());
    }
    if let Some(version) = record.version.as_deref() {
        info["version"] = Value::String(version.to_owned());
    }
    if record.stalls > 0 {
        info["stalls"] = serde_json::json!(record.stalls);
    }
    if authorized_user {
        if let Some(user) = record.authorized_user.as_deref() {
            info["authorized_user"] = Value::String(user.to_owned());
        }
    }
    connz_add_subscriptions(&mut info, subscriptions_mode, cid, &record.subscriptions);
    connz_add_tls_fields(&mut info, record.tls_info.as_ref(), false);
    ConnzEntry {
        cid: record.cid,
        value: info,
        user: record.authorized_user.clone(),
        account: None,
        mqtt_client: None,
        subscriptions: record.subscriptions.len(),
        pending_bytes: record.pending_bytes,
        in_msgs: record.in_msgs,
        out_msgs: record.out_msgs,
        in_bytes: record.in_bytes,
        out_bytes: record.out_bytes,
        last_activity: record.last_activity_wall,
        uptime: record.uptime,
        idle: now
            .duration_since(record.last_activity_wall)
            .unwrap_or_default(),
        stop: Some(record.stop_wall),
        reason: Some(record.reason),
        rtt_nanos: record.rtt_nanos,
    }
}

fn connz_matches_filters(entry: &ConnzEntry, user: &str, account: &str, mqtt_client: &str) -> bool {
    (user.is_empty() || entry.user.as_deref() == Some(user))
        && (account.is_empty() || entry.account == Some(account))
        && (mqtt_client.is_empty() || entry.mqtt_client.as_deref() == Some(mqtt_client))
}

fn connz_sort_entries(entries: &mut [ConnzEntry], sort: ConnzSort) {
    entries.sort_by(|a, b| {
        let primary = match sort {
            ConnzSort::Cid | ConnzSort::Start => a.cid.cmp(&b.cid),
            ConnzSort::Subs => b.subscriptions.cmp(&a.subscriptions),
            ConnzSort::Pending => b.pending_bytes.cmp(&a.pending_bytes),
            ConnzSort::MsgsTo => b.out_msgs.cmp(&a.out_msgs),
            ConnzSort::MsgsFrom => b.in_msgs.cmp(&a.in_msgs),
            ConnzSort::BytesTo => b.out_bytes.cmp(&a.out_bytes),
            ConnzSort::BytesFrom => b.in_bytes.cmp(&a.in_bytes),
            ConnzSort::Last => b.last_activity.cmp(&a.last_activity),
            ConnzSort::Idle => b.idle.cmp(&a.idle),
            ConnzSort::Uptime => a.uptime.cmp(&b.uptime),
            ConnzSort::Stop => b.stop.cmp(&a.stop),
            ConnzSort::Reason => a.reason.cmp(&b.reason),
            ConnzSort::Rtt => b.rtt_nanos.cmp(&a.rtt_nanos),
        };
        if primary != CmpOrdering::Equal {
            return primary;
        }
        match sort {
            ConnzSort::Cid | ConnzSort::Start | ConnzSort::Uptime | ConnzSort::Reason => {
                a.cid.cmp(&b.cid)
            }
            _ => b.cid.cmp(&a.cid),
        }
    });
}

fn connz_json(shared: &ServerShared, query: &HashMap<String, String>) -> Result<Value, String> {
    let authorized_user = decode_query_bool(query, "auth")?;
    let subscriptions = decode_connz_subs(query)?;
    let offset = decode_query_i64(query, "offset")?.max(0) as usize;
    let mut limit = decode_query_i64(query, "limit")?;
    if limit <= 0 {
        limit = 1024;
    }
    let cid_requested = decode_query_i64(query, "cid")?;
    if cid_requested < 0 {
        return Err("cid must be non-negative".to_owned());
    }
    let cid_filter = if cid_requested > 0 {
        limit = 1;
        internal_client_cid(cid_requested as u64)
    } else {
        None
    };
    let limit = limit as usize;
    let state_filter = decode_connz_state(query)?;
    let sort = decode_connz_sort(query)?;
    if sort == ConnzSort::Stop && state_filter != ConnzStateFilter::Closed {
        return Err("sort by stop only valid on closed connections".to_owned());
    }
    if sort == ConnzSort::Reason && state_filter != ConnzStateFilter::Closed {
        return Err("sort by reason only valid on closed connections".to_owned());
    }
    let user_filter = query.get("user").map(String::as_str).unwrap_or("");
    let account_filter = query.get("acc").map(String::as_str).unwrap_or("");
    let mqtt_filter = query.get("mqtt_client").map(String::as_str).unwrap_or("");
    let state = lock_state(&shared.state);
    let now = SystemTime::now();
    let now_instant = tokio::time::Instant::now();
    let mut entries: Vec<ConnzEntry> = Vec::new();
    if state_filter != ConnzStateFilter::Closed {
        if cid_requested > 0 {
            if let Some(internal) = cid_filter {
                if let Some(record) = state.clients.get(&internal) {
                    let entry = connz_open_entry(
                        &state,
                        record,
                        now_instant,
                        authorized_user,
                        subscriptions,
                    );
                    if connz_matches_filters(&entry, user_filter, account_filter, mqtt_filter) {
                        entries.push(entry);
                    }
                }
            }
        } else {
            for record in state.clients.values() {
                let entry =
                    connz_open_entry(&state, record, now_instant, authorized_user, subscriptions);
                if connz_matches_filters(&entry, user_filter, account_filter, mqtt_filter) {
                    entries.push(entry);
                }
            }
        }
    }
    if state_filter != ConnzStateFilter::Open {
        let open_cid_selected =
            state_filter == ConnzStateFilter::Any && cid_requested > 0 && !entries.is_empty();
        if !open_cid_selected {
            for record in &state.closed_clients {
                if let Some(internal) = cid_filter
                    && record.cid != internal
                {
                    continue;
                }
                let entry = connz_closed_entry(record, now, authorized_user, subscriptions);
                if connz_matches_filters(&entry, user_filter, account_filter, mqtt_filter) {
                    entries.push(entry);
                }
            }
        }
    }
    connz_sort_entries(&mut entries, sort);
    let total = entries.len();
    let values: Vec<Value> = entries
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|entry| entry.value)
        .collect();
    Ok(serde_json::json!({
        "server_id": shared.server_id,
        "now": format_rfc3339(now),
        "num_connections": values.len(),
        "total": total,
        "offset": offset,
        "limit": limit,
        "connections": values,
    }))
}

/// JSON projection of upstream `SublistStats`. Floats follow Go's shortest
/// float64 JSON (`0`, `1`, `0.5`, `1.0/3.0`, ...).
fn sublist_stats_json(stats: &SublistStats) -> Value {
    serde_json::json!({
        "num_subscriptions": stats.num_subscriptions,
        "num_cache": stats.num_cache,
        "num_inserts": stats.num_inserts,
        "num_removes": stats.num_removes,
        "num_matches": stats.num_matches,
        "cache_hit_rate": json_number_like_go(stats.cache_hit_rate),
        "max_fanout": stats.max_fanout,
        "avg_fanout": json_number_like_go(stats.avg_fanout),
    })
}

fn zero_sublist_stats() -> SublistStats {
    SublistStats {
        num_subscriptions: 0,
        num_cache: 0,
        num_inserts: 0,
        num_removes: 0,
        num_matches: 0,
        cache_hit_rate: 0.0,
        max_fanout: 0,
        avg_fanout: 0.0,
    }
}

/// Observed upstream `$SYS` sublist projection on a pristine single-node,
/// JetStream-off server (also used by S35's fixed system-account detail).
fn idle_sys_sublist_stats() -> SublistStats {
    SublistStats {
        num_subscriptions: 56,
        num_cache: 4,
        num_inserts: 56,
        num_removes: 0,
        num_matches: 5,
        cache_hit_rate: 0.2,
        max_fanout: 1,
        avg_fanout: 0.75,
    }
}

/// Upstream `SublistStats.add`: aggregate `$G` + `$SYS` for `/subsz` without
/// an `acc` filter on a pristine server before any client publish/subscribe.
fn idle_aggregate_sublist_stats() -> SublistStats {
    SublistStats {
        num_subscriptions: 60,
        num_cache: 4,
        num_inserts: 60,
        num_removes: 0,
        num_matches: 5,
        cache_hit_rate: 0.2,
        max_fanout: 1,
        avg_fanout: 0.75,
    }
}

fn g_sublist_is_pristine(stats: &SublistStats) -> bool {
    stats.num_subscriptions == 4
        && stats.num_cache == 0
        && stats.num_inserts == 4
        && stats.num_removes == 0
        && stats.num_matches == 0
}

/// One element of upstream `Subsz.Subs` for the only modeled account, `$G`.
#[derive(Clone, Serialize)]
struct SubszDetail {
    account: &'static str,
    account_tag: &'static str,
    subject: String,
    #[serde(rename = "qgroup", skip_serializing_if = "Option::is_none")]
    queue: Option<String>,
    sid: String,
    msgs: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    max: Option<u64>,
    cid: u64,
}

fn virtual_g_sub_details(jetstream: bool) -> Vec<SubszDetail> {
    // The service-import subscriptions created internally on the default
    // account by nats-server v2.15.4. Upstream shows the local delivery
    // subject, internal client id 4 and sids 1..4, plus sid 5 `$JS.API.>`
    // when JetStream is enabled.
    let mut rows = vec![
        ("1", "$SYS.REQ.ACCOUNT.PING.CONNZ"),
        ("2", "$SYS.REQ.SERVER.PING.CONNZ"),
        ("3", "$SYS.REQ.ACCOUNT.PING.STATZ"),
        ("4", "$SYS.REQ.USER.INFO"),
    ];
    if jetstream {
        rows.push(("5", "$JS.API.>"));
    }
    rows.into_iter()
        .map(|(sid, subject)| SubszDetail {
            account: "$G",
            account_tag: "$G",
            subject: subject.to_owned(),
            queue: None,
            sid: sid.to_owned(),
            msgs: 0,
            max: None,
            cid: 4,
        })
        .collect()
}

/// Upstream `Subsz` detail branch for `acc=$G`: virtual service-import
/// subscriptions plus live client subscriptions. Upstream client cid values
/// start after four internal clients (system/account clients), so the first
/// external client is cid 5; Rust's `State.next_cid` starts from zero.
fn g_subsz_details(state: &State, jetstream: bool) -> Vec<SubszDetail> {
    let mut details = virtual_g_sub_details(jetstream);
    for subscription in state.subs.values() {
        let Some(client) = state.clients.get(&subscription.client_id) else {
            continue;
        };
        details.push(SubszDetail {
            account: "$G",
            account_tag: "$G",
            subject: subscription.subject.clone(),
            queue: subscription.queue.clone(),
            sid: subscription.sid.clone(),
            msgs: subscription.delivered,
            max: (subscription.max > 0).then_some(subscription.max),
            cid: display_client_cid(client.shared.id),
        });
    }
    details
}

/// `/subsz` subset traced to nats-server v2.15.4 `monitor.go` `HandleSubsz` /
/// `Subsz`. The reference implementation aggregates every Account and walks
/// `acc.sl.localSubs`. This implementation supports the default `$G` account
/// (JS off) for both aggregate stats and `subs=1` details, zero-result
/// unknown-account filters, plus the pristine single-node aggregate/`$SYS`
/// baseline. Dynamic `$SYS`/all-account aggregates after client traffic or
/// `$SYS` subscription details remain unsupported and return 501.
fn subsz_json(
    shared: &ServerShared,
    query: &HashMap<String, String>,
) -> Result<Value, (u16, String)> {
    let bad_request = |message: String| (400, message);
    let subscriptions = decode_query_bool(query, "subs").map_err(bad_request)?;
    let requested_offset = decode_query_i64(query, "offset").map_err(bad_request)?;
    let requested_limit = decode_query_i64(query, "limit").map_err(bad_request)?;
    let offset = requested_offset.max(0);
    let limit = if requested_limit <= 0 {
        1024
    } else {
        requested_limit
    };
    let test_subject = query.get("test").map(String::as_str).unwrap_or("");
    if !test_subject.is_empty() && !is_valid_literal_subject(test_subject) {
        return Err((
            400,
            format!("invalid test subject, must be valid publish subject: {test_subject}"),
        ));
    }
    let account = query.get("acc").map(String::as_str).unwrap_or("");
    let unsupported = || (501, "subsz is not supported in this state".to_owned());
    let mut stats = zero_sublist_stats();
    let mut total = 0usize;
    let mut subscriptions_list: Option<Vec<Value>> = None;

    if subscriptions {
        if account == "$G" {
            let state = lock_state(&shared.state);
            if shared.config.jetstream && state.js_api_activity {
                return Err(unsupported());
            }
            stats = state.sublist.stats();
            let mut details = g_subsz_details(&state, shared.config.jetstream);
            drop(state);
            if !test_subject.is_empty() {
                details.retain(|detail| subject_matches_filter(test_subject, &detail.subject));
            }
            details.sort_by(|left, right| {
                (left.cid, &left.sid, &left.subject).cmp(&(right.cid, &right.sid, &right.subject))
            });
            total = details.len();
            let min_offset = usize::try_from(offset).unwrap_or(total).min(total);
            let page_limit = usize::try_from(limit).unwrap_or(total);
            let max_offset = min_offset.saturating_add(page_limit.min(total - min_offset));
            if max_offset > min_offset {
                let mut page = Vec::with_capacity(max_offset - min_offset);
                for detail in &details[min_offset..max_offset] {
                    page.push(
                        serde_json::to_value(detail)
                            .map_err(|error| bad_request(error.to_string()))?,
                    );
                }
                subscriptions_list = Some(page);
            }
        } else if !account.is_empty() && account != "$G" && account != "$SYS" {
            // Account filter matched no account: upstream still returns 200
            // with zero SublistStats, total 0 and no subscriptions_list.
        } else {
            return Err(unsupported());
        }
    } else {
        match account {
            "$G" => {
                let state = lock_state(&shared.state);
                if shared.config.jetstream && state.js_api_activity {
                    return Err(unsupported());
                }
                stats = state.sublist.stats();
            }
            "$SYS" | "" if !shared.config.jetstream => {
                let state = lock_state(&shared.state);
                let g_stats = state.sublist.stats();
                drop(state);
                if !g_sublist_is_pristine(&g_stats) {
                    return Err(unsupported());
                }
                stats = if account == "$SYS" {
                    idle_sys_sublist_stats()
                } else {
                    idle_aggregate_sublist_stats()
                };
            }
            "$SYS" | "" => return Err(unsupported()),
            _ => {
                // Unknown `acc` matches no accounts: 200 zero projection.
            }
        }
    }

    let stats_object = sublist_stats_json(&stats);
    let mut output = serde_json::Map::new();
    output.insert(
        "server_id".to_owned(),
        Value::String(shared.server_id.clone()),
    );
    output.insert(
        "now".to_owned(),
        Value::String(format_rfc3339(SystemTime::now())),
    );
    if let Value::Object(fields) = stats_object {
        for (key, value) in fields {
            output.insert(key, value);
        }
    }
    output.insert("total".to_owned(), Value::from(total));
    output.insert("offset".to_owned(), Value::from(offset));
    output.insert("limit".to_owned(), Value::from(limit));
    if let Some(page) = subscriptions_list {
        output.insert("subscriptions_list".to_owned(), Value::Array(page));
    }
    Ok(Value::Object(output))
}

/// `/jsz` JetStream-disabled projection traced to nats-server v2.15.4
/// `monitor.go` `HandleJsz`/`Jsz`. `HandleJsz` decodes every query parameter
/// in a fixed order before calling `Jsz`, even when JetStream is disabled.
/// With JS disabled, `Jsz` sets only `Disabled=true` on the zero-valued
/// `JSInfo` (plus ID/Now); the embedded zero `JetStreamStats` and empty
/// `JetStreamConfig` still marshal. `leader-only` enters the `errSkipZreq`
/// branch and returns 400 "filtered response: not leader".
///
/// JetStream-enabled `/jsz` includes machine-specific limits/store paths and
/// live stream/consumer details; it is outside S38 and explicitly 501 here.
fn jsz_json(
    shared: &ServerShared,
    query: &HashMap<String, String>,
) -> Result<Value, (u16, String)> {
    let bad_request = |message: String| (400, message);
    // Exact decode order in HandleJsz v2.15.4.
    let accounts_option = decode_query_bool(query, "accounts").map_err(bad_request)?;
    let mut streams_option = decode_query_bool(query, "streams").map_err(bad_request)?;
    let consumers_option = decode_query_bool(query, "consumers").map_err(bad_request)?;
    let _direct_consumers = decode_query_bool(query, "direct-consumers").map_err(bad_request)?;
    let config_option = decode_query_bool(query, "config").map_err(bad_request)?;
    let offset = decode_query_i64(query, "offset").map_err(bad_request)?;
    let limit = decode_query_i64(query, "limit").map_err(bad_request)?;
    let leader_only = decode_query_bool(query, "leader-only").map_err(bad_request)?;
    let raft_groups = decode_query_bool(query, "raft").map_err(bad_request)?;
    let _stream_leader_only =
        decode_query_bool(query, "stream-leader-only").map_err(bad_request)?;
    if !shared.config.jetstream {
        if leader_only {
            return Err((400, "filtered response: not leader".to_owned()));
        }
        return Ok(serde_json::json!({
            "server_id": shared.server_id,
            "now": format_rfc3339(SystemTime::now()),
            "memory": 0,
            "storage": 0,
            "reserved_memory": 0,
            "reserved_storage": 0,
            "accounts": 0,
            "ha_assets": 0,
            "api": {"total": 0, "errors": 0, "level": 0},
            "disabled": true,
            "config": {"max_memory": 0, "max_storage": 0},
            "streams": 0,
            "consumers": 0,
            "messages": 0,
            "bytes": 0,
            "total": 0,
        }));
    }

    // S39 covered the pristine account. S42 adds the top-level dynamic
    // JetStreamStats, API counters, account usage and optional stream_detail
    // summaries for the in-memory single-node subset. Consumer detail is still
    // unsupported; DIRECT.GET's header-only replies are outside the counters.
    let unsupported_dynamic = || {
        (
            501,
            "jetstream /jsz with streams or API activity is not supported".to_owned(),
        )
    };
    let (
        _pristine,
        api_total,
        api_errors,
        stream_count,
        consumer_count,
        message_count,
        memory_bytes,
        storage_bytes,
        reserved_memory,
        reserved_storage,
        stream_details,
    ) = {
        let state = lock_state(&shared.state);
        let pristine = state.js_streams.is_empty() && !state.js_api_activity;
        if !pristine && !state.js_api_metrics_exact {
            return Err(unsupported_dynamic());
        }
        let api_total = state.js_api_total;
        let api_errors = state.js_api_errors;
        let stream_count = state.js_streams.len();
        let consumer_count: usize = state
            .js_streams
            .values()
            .map(|stream| stream.consumers.len())
            .sum();
        let message_count: usize = state
            .js_streams
            .values()
            .map(|stream| stream.messages.len())
            .sum();
        let (memory_bytes, storage_bytes) = js_storage_bytes(&state.js_streams);
        let (reserved_memory, reserved_storage) = js_reserved_bytes(&state.js_streams);
        let mut stream_details = Vec::new();
        if (streams_option || consumers_option) && !pristine {
            let mut names: Vec<&String> = state.js_streams.keys().collect();
            names.sort();
            for name in names {
                let stream = &state.js_streams[name];
                let mut item = serde_json::json!({
                    "name": name,
                    "created": stream.created,
                    "state": js_state(stream),
                    "cluster": {"leader": shared.server_name},
                });
                if config_option {
                    item["config"] = jsz_target_stream_config(&stream.config);
                }
                if consumers_option && !stream.consumers.is_empty() {
                    let mut consumer_names: Vec<&String> = stream.consumers.keys().collect();
                    consumer_names.sort();
                    let mut consumer_details = Vec::with_capacity(consumer_names.len());
                    for consumer_name in consumer_names {
                        let consumer = &stream.consumers[consumer_name];
                        let mut info =
                            js_consumer_json(stream, name, consumer, "consumer_info_response");
                        if let Some(object) = info.as_object_mut() {
                            object.remove("type");
                            if !config_option {
                                object.remove("config");
                            } else if let Some(config) = object.get("config").cloned() {
                                object
                                    .insert("config".to_owned(), jsz_target_stream_config(&config));
                            }
                        }
                        consumer_details.push(info);
                    }
                    item["consumer_detail"] = Value::Array(consumer_details);
                }
                stream_details.push(item);
            }
        }
        (
            pristine,
            api_total,
            api_errors,
            stream_count,
            consumer_count,
            message_count,
            memory_bytes,
            storage_bytes,
            reserved_memory,
            reserved_storage,
            stream_details,
        )
    };
    let total_bytes = memory_bytes.saturating_add(storage_bytes);
    let Some(store_dir) = shared.config.store_dir.as_ref() else {
        return Err((
            501,
            "jetstream /jsz requires explicit store_dir in this subset".to_owned(),
        ));
    };
    let account = query.get("acc").map(String::as_str).unwrap_or("");
    // Jsz option derivation for the one modeled account: consumers implies
    // streams; streams implies accounts only when no targeted account is set;
    // a targeted existing account wins over Accounts/offset/limit.
    let mut accounts_option = accounts_option;
    if consumers_option {
        streams_option = true;
    }
    if streams_option && account.is_empty() {
        accounts_option = true;
    }
    let include_accounts = if account == "$G" {
        true
    } else if accounts_option {
        let js_offset = offset.max(0);
        let js_limit = if limit == 0 { 1024 } else { limit };
        // The sorted account list is exactly ["$G"]; negative limit skips
        // the pagination branch in Jsz and therefore includes it.
        js_limit <= 0 || js_offset < 1
    } else {
        false
    };
    let store_path = store_dir.join("jetstream");
    let store_path = store_path.to_string_lossy().into_owned();
    let max_memory = match shared.config.jetstream_max_memory {
        Some(value) if value >= 0 => value as u64,
        _ => default_jetstream_max_memory(),
    };
    let max_storage = match shared.config.jetstream_max_storage {
        Some(value) if value >= 0 => value as u64,
        _ => 1_099_511_627_776u64,
    };
    let mut jsz_config = serde_json::json!({
        "max_memory": max_memory,
        "max_storage": max_storage,
        "store_dir": store_path,
    });
    if !shared.config.jetstream_sync_interval.is_zero() {
        jsz_config["sync_interval"] =
            serde_json::json!(shared.config.jetstream_sync_interval.as_nanos() as u64);
    }
    if shared.config.jetstream_sync_always {
        jsz_config["sync_always"] = Value::Bool(true);
    }
    if matches!(shared.config.jetstream_max_memory, Some(value) if value > 0)
        && matches!(shared.config.jetstream_max_storage, Some(value) if value > 0)
    {
        jsz_config["compress_ok"] = Value::Bool(true);
    }
    if !shared.config.jetstream_domain.is_empty() {
        jsz_config["domain"] = serde_json::json!(shared.config.jetstream_domain);
    }
    if shared.config.jetstream_strict {
        jsz_config["strict"] = Value::Bool(true);
    }
    let mut output = serde_json::json!({
        "server_id": shared.server_id,
        "now": format_rfc3339(SystemTime::now()),
        "memory": memory_bytes,
        "storage": storage_bytes,
        "reserved_memory": reserved_memory,
        "reserved_storage": reserved_storage,
        "accounts": 1,
        "ha_assets": 0,
        "api": {"total": api_total, "errors": api_errors, "level": 5},
        "config": jsz_config,
        "limits": jetstream_limits_json(&shared.config),
        "streams": stream_count,
        "consumers": consumer_count,
        "messages": message_count,
        "bytes": total_bytes,
        "total": 1,
    });
    if raft_groups && stream_count > 0 {
        output["streams_leader"] = Value::from(stream_count);
    }
    if raft_groups && consumer_count > 0 {
        output["consumers_leader"] = Value::from(consumer_count);
    }
    if include_accounts {
        let mut detail = serde_json::json!({
            "name": "$G",
            "id": "$G",
            "memory": memory_bytes,
            "storage": storage_bytes,
            "reserved_memory": u64::MAX,
            "reserved_storage": u64::MAX,
            "accounts": 0,
            "ha_assets": 0,
            "api": {"total": api_total, "errors": api_errors, "level": 0},
        });
        if !stream_details.is_empty() {
            detail["stream_detail"] = Value::Array(stream_details);
        }
        output["account_details"] = serde_json::Value::Array(vec![detail]);
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subject_transform_mapping_validation_matches_upstream_rules() {
        assert_eq!(
            js_validate_mapping("s168a.*", "s168a.{{wildcard(1)}}"),
            None
        );
        assert_eq!(js_validate_mapping("s168b.*", "s168b.$1"), None);
        assert_eq!(
            js_validate_mapping("s168c.*", "s168c.{{partition(3,1)}}"),
            None
        );
        assert_eq!(
            js_validate_mapping("s168i.*.>", "s168i.{{wildcard(1)}}.>"),
            None
        );
        assert_eq!(
            js_validate_mapping("s168g.old", "s168g.{{random(10)}}"),
            None
        );
        assert_eq!(
            js_validate_mapping("s168h.old", "s168h.{{partition(4)}}"),
            None
        );
        assert_eq!(
            js_validate_mapping("s168a.*", "s168a.{{wildcard(2)}}"),
            Some(
                "invalid mapping destination: wildcard index out of range in {{wildcard(2)}}: [2]"
                    .to_owned()
            )
        );
        assert_eq!(
            js_validate_mapping("s168m.*", "s168m.{{bogus(1)}}"),
            Some("invalid mapping destination: unknown function in {{bogus(1)}}".to_owned())
        );
        assert_eq!(
            js_validate_mapping("s168n.*", "s168n.{{account-hash()}}"),
            Some(
                "invalid mapping destination: function is not available in this context in {{account-hash()}}"
                    .to_owned()
            )
        );
        assert_eq!(
            js_validate_mapping("s168q.*", "s168q.{{wildcard()}}"),
            Some(
                "invalid mapping destination: not enough arguments passed to the function in {{wildcard()}}"
                    .to_owned()
            )
        );
        assert_eq!(
            js_validate_mapping("s168u.old", "s168u.{{left(1,2)}}"),
            Some(
                "invalid mapping destination: wildcard index out of range in {{left(1,2)}}"
                    .to_owned()
            )
        );
        assert_eq!(
            js_validate_mapping("s168t.>", "out.>.x"),
            Some("invalid mapping destination: invalid transform in x".to_owned())
        );
        assert_eq!(
            js_validate_mapping("s168a.*", "s168a.out.*"),
            Some("invalid subject".to_owned())
        );
        assert_eq!(js_validate_mapping("a.*", "b.{{ Wildcard( 1 ) }}"), None);
        assert_eq!(
            js_validate_mapping("a.*", "b.{{ SplitFromLeft(1, 2) }}"),
            None
        );
        assert_eq!(
            js_validate_mapping("a.*.*", "b.{{partition(3, 1, 2)}}"),
            None
        );
        assert_eq!(
            js_validate_mapping("a.*", "b.{{ WILDCARD(1) }}"),
            Some("invalid mapping destination: unknown function in {{ WILDCARD(1) }}".to_owned())
        );
        assert_eq!(
            js_validate_mapping("a.*", "b.{{split(1,a b)}}"),
            Some(
                "invalid mapping destination: function argument is invalid or in the wrong format in {{split(1,a b)}}"
                    .to_owned()
            )
        );
        assert_eq!(js_validate_mapping("a.*", "b.{{split(1,x.y)}}"), None);
        assert_eq!(
            js_new_subject_transform_error("s168z.old", "out.{{left(1,2)}}"),
            Some(
                "invalid mapping destination: wildcard index out of range in {{left(1,2)}}"
                    .to_owned()
            )
        );
    }

    #[tokio::test]
    async fn write_timeout_retry_keeps_client_open_after_batch_progress() {
        struct RetryWriter {
            written: Arc<Mutex<Vec<u8>>>,
            first: bool,
            allow: Arc<AtomicBool>,
            waker: Arc<Mutex<Option<std::task::Waker>>>,
        }

        impl AsyncWrite for RetryWriter {
            fn poll_write(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                buf: &[u8],
            ) -> std::task::Poll<io::Result<usize>> {
                if buf.is_empty() {
                    return std::task::Poll::Ready(Ok(0));
                }
                if self.first {
                    self.first = false;
                    self.written.lock().unwrap().push(buf[0]);
                    return std::task::Poll::Ready(Ok(1));
                }
                if self.allow.load(Ordering::Acquire) {
                    self.written.lock().unwrap().extend_from_slice(buf);
                    return std::task::Poll::Ready(Ok(buf.len()));
                }
                *self.waker.lock().unwrap() = Some(cx.waker().clone());
                std::task::Poll::Pending
            }

            fn poll_flush(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }

            fn poll_shutdown(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<io::Result<()>> {
                std::task::Poll::Ready(Ok(()))
            }
        }

        let (tx, rx) = mpsc::unbounded_channel();
        let slow_consumers = Arc::new(AtomicU64::new(0));
        let slow_consumer_clients = Arc::new(AtomicU64::new(0));
        let client = Arc::new(ClientShared::new(
            1,
            "127.0.0.1:4000".parse().unwrap(),
            tx,
            None,
            false,
            4096,
            slow_consumers.clone(),
            slow_consumer_clients.clone(),
            Arc::new(AtomicU64::new(0)),
        ));
        client.connect_received.store(true, Ordering::Release);
        let allow = Arc::new(AtomicBool::new(false));
        let waker = Arc::new(Mutex::new(None));
        let written = Arc::new(Mutex::new(Vec::new()));
        let writer = RetryWriter {
            written: written.clone(),
            first: true,
            allow: allow.clone(),
            waker: waker.clone(),
        };
        let pending = client.pending_bytes.clone();
        let writer_task = tokio::spawn(write_loop(
            pending.clone(),
            Arc::downgrade(&client),
            Duration::from_millis(20),
            WriteTimeoutPolicy::Retry,
            writer,
            rx,
        ));
        assert!(client.send(Bytes::from(vec![b'x'; 128])));

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while slow_consumers.load(Ordering::Acquire) == 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "write timeout retry did not report progress"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(!client.slow_consumer.load(Ordering::Relaxed));
        assert!(!client.slow_write_deadline.load(Ordering::Relaxed));
        assert!(client.slow_consumer_retrying.load(Ordering::Acquire));

        allow.store(true, Ordering::Release);
        if let Some(waker) = waker.lock().unwrap().take() {
            waker.wake();
        }
        while written.lock().unwrap().len() < 128 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "write timeout retry did not finish the batch"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(written.lock().unwrap().len(), 128);
        assert_eq!(pending.load(Ordering::Relaxed), 0);
        assert_eq!(client.pending_bytes.load(Ordering::Relaxed), 0);
        while client.slow_consumer_retrying.load(Ordering::Acquire) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "slow consumer retry state did not clear after recovery"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(
            slow_consumer_clients.load(Ordering::Relaxed),
            slow_consumers.load(Ordering::Relaxed)
        );
        assert_eq!(
            slow_consumer_max_pending_notice(65_536),
            "Slow Consumer Detected: MaxPending of 65536 Exceeded"
        );
        assert_eq!(
            slow_consumer_timeout_notice(false, Duration::from_millis(100), 1024, 67_108_864),
            "Slow Consumer Detected: WriteDeadline of 100ms exceeded with 1024 chunks of 67108864 total bytes."
        );
        assert_eq!(
            slow_consumer_timeout_notice(true, Duration::from_millis(100), 1024, 67_108_864),
            "Slow Consumer State: WriteDeadline of 100ms exceeded with 1024 chunks of 67108864 total bytes."
        );
        assert_eq!(
            slow_consumer_recovered_notice(Duration::from_millis(1234), 1024, 67_108_864),
            "Slow Consumer Recovered: Flush took 1.234s with 1024 chunks of 67108864 total bytes."
        );

        drop(client);
        tokio::time::timeout(Duration::from_secs(1), writer_task)
            .await
            .expect("write loop exits")
            .expect("write loop task joins");
    }

    #[test]
    fn go_duration_formatting_matches_rtt_units() {
        assert_eq!(format_go_duration(0), "0s");
        assert_eq!(format_go_duration(999), "999ns");
        assert_eq!(format_go_duration(1_000), "1µs");
        assert_eq!(format_go_duration(123_456), "123.456µs");
        assert_eq!(format_go_duration(1_000_000), "1ms");
        assert_eq!(format_go_duration(1_234_567), "1.234567ms");
        assert_eq!(format_go_duration(1_000_000_000), "1s");
        assert_eq!(format_go_duration(1_500_000_000), "1.5s");
        assert_eq!(format_go_duration(1_234_567_890), "1.23456789s");
        assert_eq!(format_go_duration(60_000_000_000), "1m0s");
        assert_eq!(format_go_duration(3_723_000_000_000), "1h2m3s");
    }

    #[test]
    fn options_use_upstream_defaults_and_partial_updates() {
        let defaults = ClientOptions::default();
        assert!(defaults.verbose && defaults.pedantic && defaults.echo);
        assert!(!defaults.headers && !defaults.no_responders);

        let updated =
            parse_connect_options(r#"{"verbose":false,"headers":true}"#, defaults).unwrap();
        assert!(!updated.verbose);
        assert!(updated.pedantic);
        assert!(updated.echo);
        assert!(updated.headers);

        let updated = parse_connect_options(r#"{"protocol":1,"echo":false}"#, updated).unwrap();
        assert!(!updated.verbose);
        assert!(updated.headers);
        assert!(!updated.echo);
        assert_eq!(updated.protocol, 1);
    }

    #[test]
    fn null_fields_keep_previous_values_and_wrong_types_fail() {
        let defaults = ClientOptions::default();
        let options = parse_connect_options(
            r#"{"verbose":null,"protocol":null,"name":null}"#,
            defaults.clone(),
        )
        .unwrap();
        assert!(options.verbose);
        assert_eq!(options.protocol, 0);
        assert!(parse_connect_options(r#"{"verbose":"no"}"#, defaults.clone()).is_err());
        assert!(parse_connect_options(r#"{"protocol":1.5}"#, defaults.clone()).is_err());
        assert!(parse_connect_options(r#"[]"#, defaults.clone()).is_err());
        assert!(parse_connect_options("null", defaults).is_ok());
    }

    #[test]
    fn server_identifiers_have_nkey_shape() {
        let id = encode_nkey(13 << 3);
        assert_eq!(id.len(), 56);
        assert!(id.starts_with('N'));
        assert!(
            id.bytes()
                .all(|b| b.is_ascii_uppercase() || (b'2'..=b'7').contains(&b))
        );
    }

    #[test]
    fn no_responders_frame_matches_upstream_constant_header() {
        let frame = build_no_responders_frame("_INBOX.r", "42", "foo");
        let expected = b"HMSG _INBOX.r 42 35 35\r\nNATS/1.0 503\r\nNats-Subject: foo\r\n\r\n\r\n";
        assert_eq!(frame.as_ref(), expected);
    }

    #[test]
    fn header_frames_are_stripped_for_old_clients() {
        let header = b"NATS/1.0\r\nX-A: b\r\n\r\n";
        let with = build_frame("foo", Some("_INBOX.x"), "1", true, Some(header), b"abc");
        assert_eq!(
            with.as_ref(),
            b"HMSG foo 1 _INBOX.x 20 23\r\nNATS/1.0\r\nX-A: b\r\n\r\nabc\r\n"
        );
        let without = build_frame("foo", Some("_INBOX.x"), "1", false, Some(header), b"abc");
        assert_eq!(without.as_ref(), b"MSG foo 1 _INBOX.x 3\r\nabc\r\n");
        let plain = build_frame("foo", None, "1", true, None, b"");
        assert_eq!(plain.as_ref(), b"MSG foo 1 0\r\n\r\n");
    }

    #[test]
    fn consumer_durable_and_name_mismatch_is_rejected_defensively() {
        let error = js_parse_consumer_config(
            "C1",
            None,
            br#"{"config":{"name":"NAME1","durable_name":"DUR1"}}"#,
        )
        .expect_err("mismatched durable and name must be rejected");
        let error: Value =
            serde_json::from_slice(&error).expect("consumer durable/name error JSON");
        assert_eq!(error["error"]["code"], 400);
        assert_eq!(error["error"]["err_code"], 10132);
        assert_eq!(
            error["error"]["description"],
            "Consumer Durable and Name have to be equal if both are provided"
        );
        js_parse_consumer_config(
            "C1",
            None,
            br#"{"config":{"name":"SAME","durable_name":"SAME"}}"#,
        )
        .expect("equal durable and name must be accepted");
    }

    #[test]
    fn consumer_durable_asset_chars_use_the_durable_error_message() {
        let durable_error = js_parse_consumer_config(
            "C1",
            None,
            br#"{"config":{"name":"GOOD","durable_name":"bad*name"}}"#,
        )
        .expect_err("invalid durable name must be rejected");
        let durable_error: Value =
            serde_json::from_slice(&durable_error).expect("consumer durable asset error JSON");
        assert_eq!(durable_error["error"]["code"], 500);
        assert_eq!(durable_error["error"]["err_code"], 10052);
        assert_eq!(
            durable_error["error"]["description"],
            "consumer durable name can not contain '.', '*', '>', '\\', '/'"
        );
        let name_error = js_parse_consumer_config("C1", None, br#"{"config":{"name":"bad*name"}}"#)
            .expect_err("invalid consumer name must be rejected");
        let name_error: Value =
            serde_json::from_slice(&name_error).expect("consumer name asset error JSON");
        assert_eq!(name_error["error"]["code"], 500);
        assert_eq!(name_error["error"]["err_code"], 10052);
        assert_eq!(
            name_error["error"]["description"],
            "consumer name can not contain '.', '*', '>', '\\', '/'"
        );
    }

    #[test]
    fn consumer_max_deliver_zero_normalizes_to_unlimited() {
        let parse = |payload: &[u8]| {
            js_parse_consumer_config("C1", None, payload).expect("valid consumer config")
        };
        let zero = parse(br#"{"config":{"durable_name":"C1","max_deliver":0}}"#).0;
        assert_eq!(zero["max_deliver"], -1);
        let missing = parse(br#"{"config":{"durable_name":"C1"}}"#).0;
        assert_eq!(missing["max_deliver"], -1);
        for limit in [1, 2, 5] {
            let explicit = parse(
                format!(r#"{{"config":{{"durable_name":"C1","max_deliver":{limit}}}}}"#).as_bytes(),
            )
            .0;
            assert_eq!(explicit["max_deliver"], limit);
        }
        for negative in [-1, -2, -3] {
            let normalized = parse(
                format!(r#"{{"config":{{"durable_name":"C1","max_deliver":{negative}}}}}"#)
                    .as_bytes(),
            )
            .0;
            assert_eq!(normalized["max_deliver"], -1);
        }
    }

    #[test]
    fn consumer_max_ack_pending_zero_normalizes_to_default() {
        let parse = |payload: &[u8]| {
            js_parse_consumer_config("C1", None, payload).expect("valid consumer config")
        };
        let zero = parse(
            br#"{"config":{"durable_name":"C1","ack_policy":"explicit","max_ack_pending":0}}"#,
        )
        .0;
        assert_eq!(zero["max_ack_pending"], 1000);
        let missing = parse(br#"{"config":{"durable_name":"C1","ack_policy":"explicit"}}"#).0;
        assert_eq!(missing["max_ack_pending"], 1000);
        for limit in [1, 2, 1000] {
            let explicit = parse(
                format!(r#"{{"config":{{"durable_name":"C1","max_ack_pending":{limit}}}}}"#)
                    .as_bytes(),
            )
            .0;
            assert_eq!(explicit["max_ack_pending"], limit);
        }
        for negative in [-1, -2, -7] {
            let normalized = parse(
                format!(r#"{{"config":{{"durable_name":"C1","max_ack_pending":{negative}}}}}"#)
                    .as_bytes(),
            )
            .0;
            assert_eq!(normalized["max_ack_pending"], -1);
        }
        for payload in [
            br#"{"config":{"durable_name":"C1","ack_policy":"none"}}"#.as_slice(),
            br#"{"config":{"durable_name":"C1","ack_policy":"none","max_ack_pending":0}}"#
                .as_slice(),
        ] {
            let none = parse(payload).0;
            // Go omitempty omits the zero max_ack_pending for ack none.
            assert!(none.get("max_ack_pending").is_none());
        }
        assert_eq!(js_max_ack_pending_slots(-1), usize::MAX);
        assert_eq!(js_max_ack_pending_slots(-2), usize::MAX);
        assert_eq!(js_max_ack_pending_slots(0), 0);
        assert_eq!(js_max_ack_pending_slots(1), 1);
        assert_eq!(js_max_ack_pending_slots(1000), 1000);
    }

    #[test]
    fn consumer_max_waiting_normalizes_and_defaults() {
        let parse = |payload: &[u8]| {
            js_parse_consumer_config("C1", None, payload).expect("valid consumer config")
        };
        for missing in [false, true] {
            let payload = if missing {
                r#"{"config":{"durable_name":"C1"}}"#
            } else {
                r#"{"config":{"durable_name":"C1","max_waiting":0}}"#
            };
            assert_eq!(parse(payload.as_bytes()).0["max_waiting"], 512);
        }
        for negative in [-1, -2, -7] {
            let normalized = parse(
                format!(r#"{{"config":{{"durable_name":"C1","max_waiting":{negative}}}}}"#)
                    .as_bytes(),
            )
            .0;
            assert_eq!(normalized["max_waiting"], 512);
        }
        let positive = parse(br#"{"config":{"durable_name":"C1","max_waiting":3}}"#).0;
        assert_eq!(positive["max_waiting"], 3);
        let push_zero = parse(
            br#"{"config":{"durable_name":"P1","deliver_subject":"_INBOX.push","max_waiting":0}}"#,
        )
        .0;
        assert!(push_zero.get("max_waiting").is_none());
        let push_error = js_parse_consumer_config(
            "C1",
            None,
            br#"{"config":{"durable_name":"P1","deliver_subject":"_INBOX.push","max_waiting":3}}"#,
        )
        .expect_err("push consumer with non-zero max_waiting must be rejected");
        let push_error: Value =
            serde_json::from_slice(&push_error).expect("push max_waiting error JSON");
        assert_eq!(push_error["error"]["code"], 400);
        assert_eq!(push_error["error"]["err_code"], 10080);
        assert_eq!(
            push_error["error"]["description"],
            "consumer in push mode can not set max waiting"
        );
    }

    #[test]
    fn pull_waiting_timeout_status_includes_pending_headers() {
        assert_eq!(
            js_pull_request_timeout_header(3, 0),
            "NATS/1.0 408 Request Timeout\r\nNats-Pending-Messages: 3\r\nNats-Pending-Bytes: 0\r\n\r\n"
        );
        assert_eq!(
            js_pull_request_timeout_header(0, 0),
            "NATS/1.0 408 Request Timeout\r\nNats-Pending-Messages: 0\r\nNats-Pending-Bytes: 0\r\n\r\n"
        );
    }

    #[test]
    fn go_duration_parser_matches_upstream_examples() {
        let valid: &[(&str, i64)] = &[
            ("0", 0),
            ("0s", 0),
            ("+0", 0),
            ("-0", 0),
            ("600ms", 600_000_000),
            ("1.5s", 1_500_000_000),
            ("2h45m", 9_900_000_000_000),
            ("1h2m3s4ms5us6ns", 3_723_004_005_006),
            ("1µs", 1_000),
            ("1μs", 1_000),
            ("1us", 1_000),
            (".5s", 500_000_000),
            ("1.s", 1_000_000_000),
            ("-1.5h", -5_400_000_000_000),
            ("+2m", 120_000_000_000),
            ("-9223372036854775808ns", i64::MIN),
            ("9223372036854775807ns", i64::MAX),
            ("1m0.5s", 60_500_000_000),
            (
                "1.000000000000000000000000000000000000000001s",
                1_000_000_000,
            ),
        ];
        for (input, expected) in valid {
            assert_eq!(
                js_parse_go_duration(input),
                Some(*expected),
                "valid Go duration {input:?}"
            );
        }
        for invalid in [
            "",
            "-",
            "+",
            "1",
            "1.2",
            "1xs",
            "1e3s",
            "9223372036854775808ns",
            "-9223372036854775809ns",
            ".s",
            "1..2s",
        ] {
            assert_eq!(
                js_parse_go_duration(invalid),
                None,
                "invalid Go duration {invalid:?}"
            );
        }
    }

    #[test]
    fn message_ttl_parser_matches_upstream_examples() {
        let parsed = |value: &str| {
            let header = format!("NATS/1.0\r\nNats-TTL: {value}\r\n\r\n");
            js_message_ttl(Some(header.as_bytes()))
        };
        for (input, expected) in [
            ("1s", 1),
            ("1.5s", 1),
            ("1500ms", 1),
            ("2s", 2),
            ("1m", 60),
            ("1", 1),
            ("00", 0),
            (" 1s", 1),
            ("never", -1),
            ("NEVER", -1),
            ("Never", -1),
        ] {
            assert_eq!(
                parsed(input),
                Ok(expected),
                "valid per-message TTL {input:?}"
            );
        }
        for invalid in ["500ms", "0", "something", "-1", "-1s", "1s ", "1d", "1.0"] {
            assert_eq!(
                parsed(invalid),
                Err(()),
                "invalid per-message TTL {invalid:?}"
            );
        }
        assert_eq!(js_message_ttl(None), Ok(0));
        assert_eq!(
            js_message_ttl(Some(b"NATS/1.0\r\nNats-TTL:\r\n\r\n")),
            Ok(0)
        );
        assert_eq!(
            js_message_ttl(Some(b"NATS/1.0\r\nnats-ttl: 1s\r\n\r\n")),
            Ok(0)
        );
    }

    #[test]
    fn pull_request_json_type_errors_match_go_examples() {
        let valid = [
            r#"{}"#,
            r#"{"unknown":1}"#,
            r#"{"batch":null}"#,
            r#"{"group":null}"#,
            r#"{"no_wait":null}"#,
            r#"{"batch":-1}"#,
            r#"{"expires":-5}"#,
            r#"{"max_bytes":0,"no_wait":false,"priority":9}"#,
        ];
        for input in valid {
            let request: Value = serde_json::from_str(input).expect("valid JSON value");
            assert_eq!(
                js_pull_request_json_type_error(&request),
                None,
                "accepted Go JSON {input:?}"
            );
        }
        let invalid = [
            (
                r#"{"batch":"two"}"#,
                "json: cannot unmarshal string into Go struct field .batch of type int",
            ),
            (
                r#"{"batch":2.5}"#,
                "json: cannot unmarshal number 2.5 into Go struct field .batch of type int",
            ),
            (
                r#"{"batch":true}"#,
                "json: cannot unmarshal bool into Go struct field .batch of type int",
            ),
            (
                r#"{"batch":[1]}"#,
                "json: cannot unmarshal array into Go struct field .batch of type int",
            ),
            (
                r#"{"batch":{"x":1}}"#,
                "json: cannot unmarshal object into Go struct field .batch of type int",
            ),
            (
                r#"{"batch":9223372036854775808}"#,
                "json: cannot unmarshal number 9223372036854775808 into Go struct field .batch of type int",
            ),
            (
                r#"{"max_bytes":1.5}"#,
                "json: cannot unmarshal number 1.5 into Go struct field .max_bytes of type int",
            ),
            (
                r#"{"no_wait":1}"#,
                "json: cannot unmarshal number into Go struct field .no_wait of type bool",
            ),
            (
                r#"{"expires":"fast"}"#,
                "json: cannot unmarshal string into Go struct field .expires of type time.Duration",
            ),
            (
                r#"{"idle_heartbeat":1.5}"#,
                "json: cannot unmarshal number 1.5 into Go struct field .idle_heartbeat of type time.Duration",
            ),
            (
                r#"{"group":5}"#,
                "json: cannot unmarshal number into Go struct field .group of type string",
            ),
            (
                r#"{"id":true}"#,
                "json: cannot unmarshal bool into Go struct field .id of type string",
            ),
            (
                r#"{"min_pending":"x"}"#,
                "json: cannot unmarshal string into Go struct field .min_pending of type int64",
            ),
            (
                r#"{"min_ack_pending":1.5}"#,
                "json: cannot unmarshal number 1.5 into Go struct field .min_ack_pending of type int64",
            ),
            (
                r#"{"priority":"high"}"#,
                "json: cannot unmarshal string into Go struct field .priority of type int",
            ),
        ];
        for (input, expected) in invalid {
            let request: Value = serde_json::from_str(input).expect("valid JSON value");
            assert_eq!(
                js_pull_request_json_type_error(&request),
                Some(expected.to_owned()),
                "Go JSON type error for {input:?}"
            );
        }
        let ordered_cases = [
            (
                r#"{"no_wait":"yes","batch":"x"}"#,
                "json: cannot unmarshal string into Go struct field .no_wait of type bool",
            ),
            (
                r#"{"batch":"x","no_wait":"yes"}"#,
                "json: cannot unmarshal string into Go struct field .batch of type int",
            ),
            (
                r#"{"batch":1e3}"#,
                "json: cannot unmarshal number 1e3 into Go struct field .batch of type int",
            ),
            (
                r#"{"batch":2.50}"#,
                "json: cannot unmarshal number 2.50 into Go struct field .batch of type int",
            ),
            (
                r#"{"expires":1E+2}"#,
                "json: cannot unmarshal number 1E+2 into Go struct field .expires of type time.Duration",
            ),
        ];
        for (input, expected) in ordered_cases {
            let object: JsOrderedJsonObject =
                serde_json::from_str(input).expect("ordered JSON object");
            assert_eq!(
                js_pull_request_ordered_type_error(&object.0),
                Some(expected.to_owned()),
                "Go first type error in JSON input order for {input:?}"
            );
        }
        let syntax_cases = [
            (
                r#"{"batch":}"#,
                "invalid character '}' looking for beginning of value",
            ),
            (
                r#"{"batch":1,}"#,
                "invalid character '}' looking for beginning of object key string",
            ),
            (
                r#"{batch:1}"#,
                "invalid character 'b' looking for beginning of object key string",
            ),
            (r#"{"batch" 1}"#, "invalid character '1' after object key"),
            (
                r#"{"batch":1 "no_wait":true}"#,
                "invalid character '\"' after object key:value pair",
            ),
            (
                r#"{"batch":1}x"#,
                "invalid character 'x' after top-level value",
            ),
            (
                r#"{"batch":+1}"#,
                "invalid character '+' looking for beginning of value",
            ),
            (
                r#"{"batch":1e}"#,
                "invalid character '}' in numeric literal",
            ),
            (
                r#"{"batch":1}{"x":2}"#,
                "invalid character '{' after top-level value",
            ),
        ];
        for (input, expected) in syntax_cases {
            let error = serde_json::from_str::<Value>(input).expect_err("malformed JSON");
            assert_eq!(
                js_go_json_syntax_error_detail(input.as_bytes(), &error),
                Some(expected.to_owned()),
                "Go syntax error text for {input:?}"
            );
        }
        for (input, expected) in [
            (r#"{"expires":100000000,"idle_heartbeat":60000000}"#, true),
            (r#"{"expires":100000000,"idle_heartbeat":50000000}"#, false),
            (r#"{"expires":100000000,"idle_heartbeat":50000001}"#, true),
            (r#"{"idle_heartbeat":1}"#, true),
            (r#"{"idle_heartbeat":0}"#, false),
            (r#"{"expires":-1,"idle_heartbeat":1}"#, true),
            (r#"{"expires":-1,"idle_heartbeat":-5}"#, false),
            (
                r#"{"expires":0,"idle_heartbeat":9223372036854775807}"#,
                false,
            ),
            (r#"{"expires":null,"idle_heartbeat":null}"#, false),
        ] {
            let request: Value = serde_json::from_str(input).expect("valid heartbeat request");
            assert_eq!(
                js_pull_request_heartbeat_too_large(&request),
                expected,
                "Go heartbeat*2 > expires validation for {input:?}"
            );
        }
        for (input, expected) in [
            (r#"{}"#, false),
            (r#"{"priority":0}"#, false),
            (r#"{"priority":9}"#, false),
            (r#"{"priority":10}"#, true),
            (r#"{"priority":-1}"#, true),
            (r#"{"priority":null}"#, false),
            (r#"{"priority":9223372036854775807}"#, true),
            (r#"{"priority":-9223372036854775808}"#, true),
        ] {
            let request: Value = serde_json::from_str(input).expect("valid priority request");
            assert_eq!(
                js_pull_request_priority_out_of_range(&request),
                expected,
                "Go PriorityGroup.Priority [0,9] validation for {input:?}"
            );
        }
        let none = serde_json::json!({});
        let overflow = serde_json::json!({
            "priority_policy": "overflow",
            "priority_groups": ["g"]
        });
        let pinned = serde_json::json!({
            "priority_policy": "pinned_client",
            "priority_groups": ["g"]
        });
        for (input, config, is_json_object, expected) in [
            (
                r#"{"min_pending":1}"#,
                &none,
                true,
                Some("Not a Overflow Priority consumer"),
            ),
            (
                r#"{"min_ack_pending":-1}"#,
                &none,
                true,
                Some("Not a Overflow Priority consumer"),
            ),
            (r#"{"min_pending":0}"#, &none, true, None),
            (
                r#"{"id":"x"}"#,
                &none,
                true,
                Some("Not a Pinned Client Priority consumer"),
            ),
            (r#"{"id":""}"#, &none, true, None),
            (
                r#"{"min_pending":1}"#,
                &overflow,
                true,
                Some("Priority Group missing"),
            ),
            (r#"{"min_pending":1,"group":"g"}"#, &overflow, true, None),
            (
                r#"{"min_pending":1,"priority":10}"#,
                &overflow,
                true,
                Some("Priority must be between 0 and 9"),
            ),
            (r#"{}"#, &overflow, true, Some("Priority Group missing")),
            (
                r#"{"group":"bad"}"#,
                &overflow,
                true,
                Some("Invalid Priority Group"),
            ),
            (r#"{"group":"g"}"#, &overflow, true, None),
            (r#"{}"#, &overflow, false, None),
            (r#"{"group":"g"}"#, &pinned, true, None),
            (r#"{"id":"abc","group":"g"}"#, &pinned, true, None),
            (
                r#"{"min_pending":1}"#,
                &pinned,
                true,
                Some("Not a Overflow Priority consumer"),
            ),
        ] {
            let request: Value =
                serde_json::from_str(input).expect("valid priority policy request");
            assert_eq!(
                js_pull_request_priority_validation_error(&request, config, is_json_object),
                expected,
                "Go PriorityGroup policy validation for {input:?} with {config}"
            );
        }
        for (config, expected_error) in [
            (
                serde_json::json!({"priority_policy":"overflow"}),
                Some((
                    10159,
                    "Setting PriorityPolicy requires at least one PriorityGroup to be set",
                )),
            ),
            (
                serde_json::json!({"priority_policy":"overflow","priority_groups":[]}),
                Some((
                    10159,
                    "Setting PriorityPolicy requires at least one PriorityGroup to be set",
                )),
            ),
            (
                serde_json::json!({"priority_policy":"overflow","priority_groups":[""]}),
                Some((10161, "Group name cannot be an empty string")),
            ),
            (
                serde_json::json!({"priority_policy":"overflow","priority_groups":["bad!"]}),
                Some((
                    10162,
                    "Valid priority group name must match A-Z, a-z, 0-9, -_/=)+ and may not exceed 16 characters",
                )),
            ),
            (
                serde_json::json!({"priority_policy":"overflow","priority_groups":["abcdefghijklmnopq"]}),
                Some((
                    10162,
                    "Valid priority group name must match A-Z, a-z, 0-9, -_/=)+ and may not exceed 16 characters",
                )),
            ),
            (
                serde_json::json!({"priority_policy":"overflow","priority_groups":["A0_-/="]}),
                None,
            ),
            (
                serde_json::json!({"priority_policy":"overflow","priority_groups":["abcdefghijklmnop"]}),
                None,
            ),
            (
                serde_json::json!({"priority_policy":"pinned_client"}),
                Some((
                    10159,
                    "Setting PriorityPolicy requires at least one PriorityGroup to be set",
                )),
            ),
            (
                serde_json::json!({"priority_policy":"prioritized","priority_groups":["g"]}),
                None,
            ),
            (
                serde_json::json!({"priority_groups":["g"]}),
                Some((
                    10196,
                    "consumer can not have priority groups when policy is none",
                )),
            ),
            (
                serde_json::json!({"priority_timeout":1}),
                Some((10197, "PinnedTTL cannot be set when PriorityPolicy is none")),
            ),
            (
                serde_json::json!({"priority_policy":"overflow","priority_groups":["g"],"priority_timeout":1}),
                None,
            ),
            (
                serde_json::json!({"priority_policy":"overflow","priority_groups":["g"],"deliver_subject":"out"}),
                Some((10178, "priority groups can not be used with push consumers")),
            ),
        ] {
            let payload = serde_json::json!({"config": config}).to_string();
            let parsed = js_parse_consumer_config("C1", None, payload.as_bytes());
            match expected_error {
                Some((code, description)) => {
                    let error = parsed.expect_err("invalid priority consumer config");
                    let error: Value =
                        serde_json::from_slice(&error).expect("consumer config error JSON");
                    assert_eq!(error["error"]["code"], 400);
                    assert_eq!(error["error"]["err_code"], code);
                    assert_eq!(error["error"]["description"], description);
                }
                None => {
                    parsed.unwrap_or_else(|error| {
                        panic!(
                            "valid priority consumer config rejected: {}",
                            String::from_utf8_lossy(&error)
                        )
                    });
                }
            }
        }
        for (config, expected_timeout) in [
            (
                serde_json::json!({"priority_policy":"pinned_client","priority_groups":["g"]}),
                120_000_000_000u64,
            ),
            (
                serde_json::json!({"priority_policy":"pinned_client","priority_groups":["g"],"priority_timeout":0}),
                120_000_000_000u64,
            ),
            (
                serde_json::json!({"priority_policy":"pinned_client","priority_groups":["g"],"priority_timeout":-1}),
                120_000_000_000u64,
            ),
            (
                serde_json::json!({"priority_policy":"pinned_client","priority_groups":["g"],"priority_timeout":1}),
                1u64,
            ),
            (
                serde_json::json!({"priority_policy":"overflow","priority_groups":["g"]}),
                0u64,
            ),
        ] {
            let payload = serde_json::json!({"config": config}).to_string();
            let (parsed, _) =
                js_parse_consumer_config("C1", None, payload.as_bytes()).expect("valid config");
            assert_eq!(
                parsed["priority_timeout"].as_u64().unwrap_or(0),
                expected_timeout,
                "Go pinned priority_timeout default for {config}"
            );
        }
    }

    #[test]
    fn stall_gate_opens_above_three_quarters_and_closes_below() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let client = ClientShared::new(
            1,
            "127.0.0.1:4000".parse().unwrap(),
            tx,
            None,
            false,
            4096,
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(0)),
        );
        assert!(client.send(Bytes::from(vec![b'a'; 3072])));
        assert!(client.stall_snapshot().is_none());
        assert!(client.send(Bytes::from(vec![b'b'; 1])));
        let (gate, pending) = client.stall_snapshot().expect("gate above 75%");
        assert_eq!(pending, 3073);
        assert!(!*gate.closed.borrow());
        client.maybe_close_stall_gate(3072);
        assert!(
            client.stall_snapshot().is_some(),
            "gate remains at exactly 75%"
        );
        client.maybe_close_stall_gate(3071);
        assert!(client.stall_snapshot().is_none());
        assert!(*gate.closed.borrow());
    }
}

#[cfg(test)]
mod persistence_failure_tests {
    use super::*;
    use futures_util::StreamExt;

    #[test]
    fn failed_snapshot_rename_reports_false_and_removes_temporary_file() {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "nats-rs-snapshot-rename-failure-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
        let snapshot = base.join("jetstream").join("nats-rs-state-v1.json");
        // A directory at the final file path makes rename fail after the
        // temporary file has been written and synced.
        std::fs::create_dir_all(&snapshot).unwrap();
        // Start without a store so Windows does not try to read the directory
        // as a snapshot file during construction, then point persistence at it.
        let mut state = State::new(4, None).unwrap();
        state.file_store_path = Some(snapshot.clone());
        assert!(!state.persist_file_streams());
        assert!(state.file_persist_pending);
        assert!(state.file_persist_retry_at.is_some());
        assert_eq!(state.file_persist_failures, 1);
        assert!(snapshot.is_dir());
        assert!(!snapshot.with_extension("json.tmp").exists());
        std::fs::remove_dir(&snapshot).unwrap();
        std::fs::write(&snapshot, b"old-snapshot").unwrap();
        assert!(state.persist_file_streams());
        assert!(!state.file_persist_pending);
        assert!(state.file_persist_retry_at.is_none());
        assert_eq!(state.file_persist_failures, 0);
        std::fs::remove_dir_all(base).unwrap();
    }

    async fn wait_for_persisted_consumer_delivery(
        snapshot: &std::path::Path,
        stream: &str,
        consumer: &str,
        delivered_consumer_seq: u64,
    ) -> PersistedFileState {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            if let Ok(bytes) = std::fs::read(snapshot) {
                if let Ok(saved) = serde_json::from_slice::<PersistedFileState>(&bytes) {
                    if saved
                        .streams
                        .get(stream)
                        .and_then(|stream| stream.consumers.iter().find(|c| c.name == consumer))
                        .is_some_and(|consumer| {
                            consumer.delivered_consumer_seq >= delivered_consumer_seq
                        })
                    {
                        return saved;
                    }
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "persisted {stream}/{consumer} delivery did not reach {delivered_consumer_seq} within 15s"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[test]
    fn corrupt_or_unsupported_file_snapshot_refuses_startup_instead_of_silently_dropping_state() {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "nats-rs-snapshot-fail-closed-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
        std::fs::create_dir_all(&base).unwrap();

        // First startup has no snapshot and is allowed to initialize empty.
        let missing = base.join("missing.json");
        assert!(State::new(4, Some(missing)).is_ok());
        // A valid empty version-1 snapshot is also accepted.
        let valid = base.join("valid.json");
        std::fs::write(&valid, br#"{"version":1,"streams":{}}"#).unwrap();
        assert!(State::new(4, Some(valid)).is_ok());

        let corrupt = base.join("corrupt.json");
        std::fs::write(&corrupt, b"{not-json").unwrap();
        let error = match State::new(4, Some(corrupt)) {
            Ok(_) => panic!("corrupt snapshot must not fall back to an empty server"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(
            error
                .to_string()
                .contains("cannot decode file stream snapshot")
        );

        let unsupported = base.join("unsupported.json");
        std::fs::write(&unsupported, br#"{"version":2,"streams":{}}"#).unwrap();
        let error = match State::new(4, Some(unsupported)) {
            Ok(_) => panic!("unknown snapshot version must not be silently discarded"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(
            error
                .to_string()
                .contains("unsupported file stream snapshot version 2")
        );

        std::fs::remove_dir_all(base).unwrap();
    }

    #[tokio::test]
    async fn public_server_start_propagates_corrupt_snapshot_error_and_accepts_valid_snapshot() {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "nats-rs-start-snapshot-fail-closed-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
        let snapshot = base.join("jetstream").join("nats-rs-state-v1.json");
        std::fs::create_dir_all(snapshot.parent().unwrap()).unwrap();

        std::fs::write(&snapshot, b"{not-json").unwrap();
        let config = ServerConfig {
            port: 0,
            jetstream: true,
            store_dir: Some(base.clone()),
            ..Default::default()
        };
        let error = match Server::start(config.clone()).await {
            Ok(_) => panic!("public startup must fail on corrupt file snapshot"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(
            error
                .to_string()
                .contains("cannot decode file stream snapshot")
        );

        std::fs::write(&snapshot, br#"{"version":1,"streams":{}}"#).unwrap();
        let running = Server::start(config)
            .await
            .expect("valid empty v1 snapshot must allow startup");
        running.shutdown().await;
        std::fs::remove_dir_all(base).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn background_redelivery_to_waiting_pull_request_is_persisted_before_shutdown() {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "nats-rs-background-redelivery-persist-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
        let snapshot = base.join("jetstream").join("nats-rs-state-v1.json");
        let config = ServerConfig {
            port: 0,
            jetstream: true,
            store_dir: Some(base.clone()),
            ..Default::default()
        };
        let running = Server::start(config)
            .await
            .expect("start file-backed candidate server");
        let client = async_nats::connect(format!("nats://127.0.0.1:{}", running.addr().port()))
            .await
            .expect("connect candidate");
        let js = async_nats::jetstream::new(client.clone());
        let stream = js
            .create_stream(async_nats::jetstream::stream::Config {
                name: "JOBS".into(),
                subjects: vec!["jobs.*".into()],
                storage: async_nats::jetstream::stream::StorageType::File,
                retention: async_nats::jetstream::stream::RetentionPolicy::WorkQueue,
                ..Default::default()
            })
            .await
            .expect("create file WorkQueue stream");
        js.publish("jobs.one", bytes::Bytes::from_static(b"one"))
            .await
            .expect("publish request")
            .await
            .expect("publish ack");
        let consumer: async_nats::jetstream::consumer::PullConsumer = stream
            .create_consumer(async_nats::jetstream::consumer::pull::Config {
                durable_name: Some("W1".into()),
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                ack_wait: Duration::from_millis(250),
                ..Default::default()
            })
            .await
            .expect("create durable pull consumer");
        let inbox = client.new_inbox();
        let mut replies = client
            .subscribe(inbox.clone())
            .await
            .expect("subscribe first pull");
        client.flush().await.expect("flush first inbox");
        client
            .publish_with_reply(
                "$JS.API.CONSUMER.MSG.NEXT.JOBS.W1",
                inbox,
                bytes::Bytes::from_static(b"1"),
            )
            .await
            .expect("request first delivery");
        client.flush().await.expect("flush first request");
        let first = tokio::time::timeout(Duration::from_secs(8), replies.next())
            .await
            .expect("first delivery timed out")
            .expect("first delivery stream closed");
        assert_eq!(first.payload.as_ref(), b"one");
        let first_reply = first.reply.clone().expect("first ack reply");
        // Leave the first delivery unacked. A second waiting request must be
        // served by the maintenance tick's time-based redelivery, which is
        // the background mutation path that needs a durable snapshot update.
        let waiting_inbox = client.new_inbox();
        let mut waiting_replies = client
            .subscribe(waiting_inbox.clone())
            .await
            .expect("subscribe waiting pull");
        client.flush().await.expect("flush waiting inbox");
        client
            .publish_with_reply(
                "$JS.API.CONSUMER.MSG.NEXT.JOBS.W1",
                waiting_inbox,
                bytes::Bytes::from_static(b"1"),
            )
            .await
            .expect("request waiting delivery");
        client.flush().await.expect("flush waiting request");
        let redelivered = tokio::time::timeout(Duration::from_secs(15), waiting_replies.next())
            .await
            .expect("background redelivery timed out")
            .expect("waiting request stream closed");
        assert_eq!(redelivered.payload.as_ref(), b"one");
        assert_ne!(
            redelivered.reply.expect("redelivery ack reply"),
            first_reply
        );
        // Do not issue another ConsumerInfo API call here: that API path
        // persists the whole state and would mask whether the background
        // redelivery itself triggered snapshot persistence.
        wait_for_persisted_consumer_delivery(&snapshot, "JOBS", "W1", 2).await;
        drop(waiting_replies);
        drop(replies);
        drop(consumer);
        drop(stream);
        drop(js);
        drop(client);
        running.shutdown().await;
        let saved: PersistedFileState =
            serde_json::from_slice(&std::fs::read(&snapshot).expect("read saved snapshot"))
                .expect("decode saved snapshot");
        let saved_consumer = &saved.streams["JOBS"]
            .consumers
            .iter()
            .find(|consumer| consumer.name == "W1")
            .expect("saved W1");
        assert_eq!(saved_consumer.delivered_consumer_seq, 2);
        assert_eq!(saved_consumer.pending.len(), 1);
        assert_eq!(saved_consumer.pending[0].deliveries, 2);

        let restarted = Server::start(ServerConfig {
            port: 0,
            jetstream: true,
            store_dir: Some(base.clone()),
            ..Default::default()
        })
        .await
        .expect("restart from background-redelivery snapshot");
        let client2 = async_nats::connect(format!("nats://127.0.0.1:{}", restarted.addr().port()))
            .await
            .expect("connect restarted candidate");
        let js2 = async_nats::jetstream::new(client2.clone());
        let stream2 = js2.get_stream("JOBS").await.expect("get recovered JOBS");
        let mut consumer2: async_nats::jetstream::consumer::PullConsumer =
            stream2.get_consumer("W1").await.expect("get recovered W1");
        let recovered = consumer2.info().await.expect("info recovered W1");
        assert_eq!(recovered.delivered.consumer_sequence, 2);
        assert_eq!(recovered.num_ack_pending, 1);
        assert_eq!(recovered.num_redelivered, 1);
        drop(consumer2);
        drop(stream2);
        drop(js2);
        drop(client2);
        restarted.shutdown().await;

        std::fs::remove_dir_all(base).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn background_push_redelivery_is_persisted_before_shutdown() {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "nats-rs-background-push-redelivery-persist-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
        let snapshot = base.join("jetstream").join("nats-rs-state-v1.json");
        let running = Server::start(ServerConfig {
            port: 0,
            jetstream: true,
            store_dir: Some(base.clone()),
            ..Default::default()
        })
        .await
        .expect("start file-backed push candidate");
        let client = async_nats::connect(format!("nats://127.0.0.1:{}", running.addr().port()))
            .await
            .expect("connect push candidate");
        let js = async_nats::jetstream::new(client.clone());
        let stream = js
            .create_stream(async_nats::jetstream::stream::Config {
                name: "EVENTS".into(),
                subjects: vec!["events.*".into()],
                storage: async_nats::jetstream::stream::StorageType::File,
                ..Default::default()
            })
            .await
            .expect("create file events stream");
        let push: async_nats::jetstream::consumer::PushConsumer = stream
            .create_consumer(async_nats::jetstream::consumer::push::Config {
                durable_name: Some("P1".into()),
                deliver_subject: "deliver.p1".into(),
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                // Leave a wide window after the first redelivery so cleanup
                // and graceful shutdown cannot race a second expiry on a
                // loaded CI runner. The single redelivery still proves the
                // maintenance-tick persistence path under test.
                ack_wait: Duration::from_secs(2),
                ..Default::default()
            })
            .await
            .expect("create durable push consumer");
        let mut deliveries = push
            .messages()
            .await
            .expect("subscribe typed push delivery subject");
        js.publish("events.one", bytes::Bytes::from_static(b"one"))
            .await
            .expect("publish push event request")
            .await
            .expect("publish push event ack");
        let first = tokio::time::timeout(Duration::from_secs(8), deliveries.next())
            .await
            .expect("first push delivery timed out")
            .expect("push delivery stream closed")
            .expect("first push delivery error");
        assert_eq!(first.payload.as_ref(), b"one");
        let first_reply = first.reply.clone().expect("first push ack reply");
        // Deliberately leave the first delivery unacked. The maintenance tick
        // must redeliver it and its dirty-state detection must save the new
        // delivered/pending projection for this push consumer too.
        let redelivered = tokio::time::timeout(Duration::from_secs(15), deliveries.next())
            .await
            .expect("background push redelivery timed out")
            .expect("push redelivery stream closed")
            .expect("push redelivery error");
        assert_eq!(redelivered.payload.as_ref(), b"one");
        assert_ne!(
            redelivered
                .reply
                .as_ref()
                .expect("push redelivery ack reply"),
            &first_reply
        );
        wait_for_persisted_consumer_delivery(&snapshot, "EVENTS", "P1", 2).await;
        drop(deliveries);
        drop(push);
        drop(stream);
        drop(js);
        drop(client);
        running.shutdown().await;
        let saved: PersistedFileState =
            serde_json::from_slice(&std::fs::read(&snapshot).expect("read push snapshot"))
                .expect("decode push snapshot");
        let saved_consumer = &saved.streams["EVENTS"]
            .consumers
            .iter()
            .find(|consumer| consumer.name == "P1")
            .expect("saved P1");
        assert_eq!(saved_consumer.delivered_consumer_seq, 2);
        assert_eq!(saved_consumer.pending.len(), 1);
        assert_eq!(saved_consumer.pending[0].deliveries, 2);

        let restarted = Server::start(ServerConfig {
            port: 0,
            jetstream: true,
            store_dir: Some(base.clone()),
            ..Default::default()
        })
        .await
        .expect("restart from push-redelivery snapshot");
        let client2 = async_nats::connect(format!("nats://127.0.0.1:{}", restarted.addr().port()))
            .await
            .expect("connect restarted push candidate");
        let js2 = async_nats::jetstream::new(client2.clone());
        let stream2 = js2
            .get_stream("EVENTS")
            .await
            .expect("get recovered EVENTS");
        let mut consumer2: async_nats::jetstream::consumer::PushConsumer =
            stream2.get_consumer("P1").await.expect("get recovered P1");
        let recovered = consumer2.info().await.expect("info recovered P1");
        assert_eq!(recovered.delivered.consumer_sequence, 2);
        assert_eq!(recovered.num_ack_pending, 1);
        assert_eq!(recovered.num_redelivered, 1);
        drop(consumer2);
        drop(stream2);
        drop(js2);
        drop(client2);
        restarted.shutdown().await;

        std::fs::remove_dir_all(base).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rate_limit_reserved_message_is_persisted_for_restart() {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "nats-rs-rate-reservation-persist-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
        let snapshot = base.join("jetstream").join("nats-rs-state-v1.json");
        let running = Server::start(ServerConfig {
            port: 0,
            jetstream: true,
            store_dir: Some(base.clone()),
            ..Default::default()
        })
        .await
        .expect("start file-backed rate candidate");
        let client = async_nats::connect(format!("nats://127.0.0.1:{}", running.addr().port()))
            .await
            .expect("connect rate candidate");
        let js = async_nats::jetstream::new(client.clone());
        let stream = js
            .create_stream(async_nats::jetstream::stream::Config {
                name: "RATE".into(),
                subjects: vec!["rate.*".into()],
                storage: async_nats::jetstream::stream::StorageType::File,
                max_message_size: 70,
                ..Default::default()
            })
            .await
            .expect("create file rate stream");
        for (subject, payload) in [("rate.a", b"a"), ("rate.b", b"b")] {
            js.publish(subject, bytes::Bytes::from_static(payload))
                .await
                .expect("publish rate request")
                .await
                .expect("publish rate ack");
        }
        let push: async_nats::jetstream::consumer::PushConsumer = stream
            .create_consumer(async_nats::jetstream::consumer::push::Config {
                durable_name: Some("R8".into()),
                deliver_subject: "delivery.rate".into(),
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                ack_wait: Duration::from_secs(30),
                rate_limit: 100,
                ..Default::default()
            })
            .await
            .expect("create rate-limited push consumer");
        let mut deliveries = push.messages().await.expect("subscribe rate messages");
        let first = tokio::time::timeout(Duration::from_secs(30), deliveries.next())
            .await
            .expect("first rate delivery timed out")
            .expect("rate stream ended")
            .expect("first rate delivery error");
        assert_eq!(first.payload.as_ref(), b"a");
        // Do not wait for the second delivery: it is selected and sleeping on
        // its rate reservation. Poll the atomically replaced snapshot until
        // the maintenance tick has persisted that reservation instead of
        // assuming a fixed sleep is enough on a loaded CI runner.
        let persist_deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        let mut persisted_reservation = false;
        while tokio::time::Instant::now() < persist_deadline {
            if let Ok(bytes) = std::fs::read(&snapshot) {
                if let Ok(candidate) = serde_json::from_slice::<PersistedFileState>(&bytes) {
                    if candidate
                        .streams
                        .get("RATE")
                        .and_then(|stream| stream.consumers.iter().find(|c| c.name == "R8"))
                        .is_some_and(|consumer| consumer.rate_reserved_kind == Some(1))
                    {
                        persisted_reservation = true;
                        break;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            persisted_reservation,
            "rate reservation was not persisted within 90s"
        );
        drop(deliveries);
        drop(push);
        drop(stream);
        drop(js);
        drop(client);
        running.shutdown().await;
        let saved: PersistedFileState =
            serde_json::from_slice(&std::fs::read(&snapshot).expect("read rate snapshot"))
                .expect("decode rate snapshot");
        let saved_consumer = &saved.streams["RATE"]
            .consumers
            .iter()
            .find(|consumer| consumer.name == "R8")
            .expect("saved R8");
        assert_eq!(saved_consumer.rate_reserved_kind, Some(1));
        assert_eq!(saved_consumer.rate_reserved_seq, 2);
        assert!(saved_consumer.rate_wait_until_unix_ms.is_some());
        assert!(saved_consumer.rate_tokens.is_some());
        assert_eq!(saved_consumer.rate_bps, 100);
        let reserved = saved_consumer
            .rate_reserved_message
            .as_ref()
            .expect("saved reserved message");
        assert_eq!(reserved.seq, 2);
        assert_eq!(reserved.data.as_slice(), b"b");

        let restarted = Server::start(ServerConfig {
            port: 0,
            jetstream: true,
            store_dir: Some(base.clone()),
            ..Default::default()
        })
        .await
        .expect("restart from rate-reservation snapshot");
        let client2 = async_nats::connect(format!("nats://127.0.0.1:{}", restarted.addr().port()))
            .await
            .expect("connect restarted rate candidate");
        let js2 = async_nats::jetstream::new(client2.clone());
        let stream2 = js2.get_stream("RATE").await.expect("get recovered RATE");
        let mut push2: async_nats::jetstream::consumer::PushConsumer =
            stream2.get_consumer("R8").await.expect("get recovered R8");
        let mut deliveries2 = push2
            .messages()
            .await
            .expect("subscribe recovered rate messages");
        let recovered = tokio::time::timeout(Duration::from_secs(8), deliveries2.next())
            .await
            .expect("recovered reserved delivery timed out")
            .expect("recovered rate stream ended")
            .expect("recovered rate delivery error");
        assert_eq!(recovered.payload.as_ref(), b"b");
        assert!(
            recovered.reply.is_some(),
            "recovered reserved delivery ack reply"
        );
        let info = push2.info().await.expect("info recovered R8");
        assert_eq!(info.delivered.consumer_sequence, 2);
        assert_eq!(info.num_ack_pending, 2);
        assert_eq!(info.num_redelivered, 0);
        drop(deliveries2);
        drop(push2);
        drop(stream2);
        drop(js2);
        drop(client2);
        restarted.shutdown().await;

        // Generated v0.399-era snapshots predate the optional rate fields.
        // Removing them from this real snapshot must still load as version 1
        // with safe defaults rather than rejecting the file as corrupt.
        let mut legacy: Value =
            serde_json::from_slice(&std::fs::read(&snapshot).expect("read rate snapshot again"))
                .expect("decode rate snapshot as generic JSON");
        let saved_consumer = legacy["streams"]["RATE"]["consumers"]
            .as_array_mut()
            .expect("RATE consumers array")
            .iter_mut()
            .find(|consumer| consumer["name"] == "R8")
            .expect("generic saved R8");
        for field in [
            "rate_tokens",
            "rate_last_refill_unix_ms",
            "rate_bps",
            "rate_wait_until_unix_ms",
            "rate_reserved_kind",
            "rate_reserved_seq",
            "rate_reserved_deliveries",
            "rate_reserved_message",
        ] {
            saved_consumer.as_object_mut().unwrap().remove(field);
        }
        std::fs::write(&snapshot, serde_json::to_vec(&legacy).unwrap()).unwrap();
        let legacy_state = State::new(4, Some(snapshot))
            .expect("v0.399-style v1 snapshot without rate fields remains loadable");
        let legacy_consumer = &legacy_state.js_streams["RATE"].consumers["R8"];
        assert!(legacy_consumer.rate_tokens.is_none());
        assert!(legacy_consumer.rate_wait_until.is_none());
        assert_eq!(legacy_consumer.rate_bps, 0);
        assert!(legacy_consumer.rate_reserved_kind.is_none());
        assert!(legacy_consumer.rate_reserved_message.is_none());
        std::fs::remove_dir_all(base).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn maintenance_retries_failed_file_snapshot_write_until_success() {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "nats-rs-maintenance-persist-retry-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
        let snapshot = base.join("jetstream").join("nats-rs-state-v1.json");
        let running = Server::start(ServerConfig {
            port: 0,
            jetstream: true,
            store_dir: Some(base.clone()),
            ..Default::default()
        })
        .await
        .expect("start file-backed retry candidate");
        let client = async_nats::connect(format!("nats://127.0.0.1:{}", running.addr().port()))
            .await
            .expect("connect retry candidate");
        let js = async_nats::jetstream::new(client.clone());
        let stream = js
            .create_stream(async_nats::jetstream::stream::Config {
                name: "RETRY".into(),
                subjects: vec!["retry.*".into()],
                storage: async_nats::jetstream::stream::StorageType::File,
                ..Default::default()
            })
            .await
            .expect("create retry stream");
        js.publish("retry.one", bytes::Bytes::from_static(b"one"))
            .await
            .expect("first retry publish request")
            .await
            .expect("first retry publish ack");
        let first_saved: PersistedFileState =
            serde_json::from_slice(&std::fs::read(&snapshot).expect("first retry snapshot"))
                .expect("decode first retry snapshot");
        assert_eq!(first_saved.streams["RETRY"].messages.len(), 1);

        // Make the live server's next request-path write fail after creating
        // and syncing its temporary file: a directory occupies final path.
        std::fs::remove_file(&snapshot).expect("remove committed snapshot");
        std::fs::create_dir(&snapshot).expect("block snapshot path with directory");
        js.publish("retry.two", bytes::Bytes::from_static(b"two"))
            .await
            .expect("second retry publish request")
            .await
            .expect("request path still acks on persistence failure");
        // Clear the transient obstruction. No further API/publish/delivery is
        // issued: only the maintenance tick can retry the pending snapshot.
        std::fs::remove_dir(&snapshot).expect("clear snapshot obstruction");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let recovered = loop {
            if let Ok(bytes) = std::fs::read(&snapshot) {
                if let Ok(saved) = serde_json::from_slice::<PersistedFileState>(&bytes) {
                    if saved
                        .streams
                        .get("RETRY")
                        .is_some_and(|stream| stream.messages.len() == 2)
                    {
                        break saved;
                    }
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "maintenance did not commit the pending snapshot after obstruction cleared"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(recovered.streams["RETRY"].messages.len(), 2);
        assert!(!snapshot.with_extension("json.tmp").exists());
        drop(stream);
        drop(js);
        drop(client);
        running.shutdown().await;
        std::fs::remove_dir_all(base).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn graceful_shutdown_flushes_pending_failed_snapshot_write() {
        let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "nats-rs-graceful-pending-flush-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
        let snapshot = base.join("jetstream").join("nats-rs-state-v1.json");
        let running = Server::start(ServerConfig {
            port: 0,
            jetstream: true,
            store_dir: Some(base.clone()),
            ..Default::default()
        })
        .await
        .expect("start file-backed shutdown-flush candidate");
        let client = async_nats::connect(format!("nats://127.0.0.1:{}", running.addr().port()))
            .await
            .expect("connect shutdown-flush candidate");
        let js = async_nats::jetstream::new(client.clone());
        let stream = js
            .create_stream(async_nats::jetstream::stream::Config {
                name: "SHUT".into(),
                subjects: vec!["shut.*".into()],
                storage: async_nats::jetstream::stream::StorageType::File,
                ..Default::default()
            })
            .await
            .expect("create shutdown stream");
        js.publish("shut.one", bytes::Bytes::from_static(b"one"))
            .await
            .expect("first shutdown publish request")
            .await
            .expect("first shutdown publish ack");
        std::fs::remove_file(&snapshot).expect("remove committed snapshot");
        std::fs::create_dir(&snapshot).expect("block snapshot path with directory");
        js.publish("shut.two", bytes::Bytes::from_static(b"two"))
            .await
            .expect("second shutdown publish request")
            .await
            .expect("request still acks when write fails");
        std::fs::remove_dir(&snapshot).expect("clear obstruction before shutdown");
        drop(stream);
        drop(js);
        drop(client);
        // Leave the retry backoff pending: only the graceful shutdown flush
        // can commit the replacement snapshot during this short interval.
        running.shutdown().await;
        let saved: PersistedFileState = serde_json::from_slice(
            &std::fs::read(&snapshot).expect("read shutdown-flushed snapshot"),
        )
        .expect("decode shutdown-flushed snapshot");
        assert_eq!(saved.streams["SHUT"].messages.len(), 2);
        assert!(!snapshot.with_extension("json.tmp").exists());
        std::fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn cron_schedule_parser_and_next_match_upstream_vectors() {
        let vectors = [
            (
                "*/2 * * * * *",
                "2027-01-01T00:00:00.5Z",
                "2027-01-01T00:00:02Z",
            ),
            (
                "0 0 0 1 1 *",
                "2027-01-01T00:00:00Z",
                "2028-01-01T00:00:00Z",
            ),
            (
                "0 0 0 29 2 *",
                "2027-01-01T00:00:00Z",
                "2028-02-29T00:00:00Z",
            ),
            (
                "30 15 10 ? * mon",
                "2027-01-01T00:00:00Z",
                "2027-01-04T10:15:30Z",
            ),
            (
                "0 0 0 15 * mon",
                "2027-01-01T00:00:00Z",
                "2027-01-04T00:00:00Z",
            ),
            (
                "0 0 0 * * 5-6",
                "2027-01-01T00:00:00Z",
                "2027-01-02T00:00:00Z",
            ),
            (
                "0 0 0 1-5/2 * *",
                "2027-01-01T00:00:00Z",
                "2027-01-03T00:00:00Z",
            ),
            (
                "5/20 * * * * *",
                "2027-01-01T00:00:00Z",
                "2027-01-01T00:00:05Z",
            ),
            (
                "0 0 0 1 jan,mar *",
                "2027-01-01T00:00:00Z",
                "2027-03-01T00:00:00Z",
            ),
            (
                "0 0 12 * * ?",
                "2027-01-01T00:00:00Z",
                "2027-01-01T12:00:00Z",
            ),
            (
                "0 0 0 1 jan *",
                "2027-03-15T12:00:00Z",
                "2028-01-01T00:00:00Z",
            ),
            (
                "0 0 0 * * *",
                "2027-12-31T23:59:59.5Z",
                "2028-01-01T00:00:00Z",
            ),
            (
                "0 0 0 29 2 *",
                "2028-02-29T00:00:00Z",
                "2032-02-29T00:00:00Z",
            ),
            (
                "0-10/3 * * * * *",
                "2027-01-01T00:00:00Z",
                "2027-01-01T00:00:03Z",
            ),
            (
                "5/2 * * * * *",
                "2027-01-01T00:00:00Z",
                "2027-01-01T00:00:05Z",
            ),
            (
                "0 0 0 1 1 0",
                "2027-01-01T00:00:00Z",
                "2027-01-03T00:00:00Z",
            ),
            (
                "0 0 0 1 1 5",
                "2027-01-01T00:00:00Z",
                "2027-01-08T00:00:00Z",
            ),
            (
                "0 0 0 ? * 0",
                "2027-01-01T00:00:00Z",
                "2027-01-03T00:00:00Z",
            ),
            (
                "0 0 0 1 1 ?",
                "2027-01-01T00:00:00Z",
                "2028-01-01T00:00:00Z",
            ),
            (
                "0 0 0 * * *",
                "2027-01-01T00:00:00.999Z",
                "2027-01-02T00:00:00Z",
            ),
            (
                "0 0 0 * * 1",
                "2027-01-02T00:00:00Z",
                "2027-01-04T00:00:00Z",
            ),
            (
                "0 0 0 1 JAN *",
                "2027-01-01T00:00:00Z",
                "2028-01-01T00:00:00Z",
            ),
            (
                "0 0 0 1 jan-mar *",
                "2027-01-01T00:00:00Z",
                "2027-02-01T00:00:00Z",
            ),
            (
                "0 0 0 31 1,3 *",
                "2027-01-01T00:00:00Z",
                "2027-01-31T00:00:00Z",
            ),
            (
                "0 0 0 * * 1-5/2",
                "2027-01-01T00:00:00Z",
                "2027-01-04T00:00:00Z",
            ),
            (
                "0 0 0 1 1 *",
                "2027-01-01T00:00:00.999Z",
                "2028-01-01T00:00:00Z",
            ),
            ("@hourly", "2027-01-01T00:30:00Z", "2027-01-01T01:00:00Z"),
            ("@daily", "2027-01-01T00:30:00Z", "2027-01-02T00:00:00Z"),
            ("@midnight", "2027-01-01T00:30:00Z", "2027-01-02T00:00:00Z"),
            ("@weekly", "2027-01-01T00:30:00Z", "2027-01-03T00:00:00Z"),
            ("@monthly", "2027-01-15T00:00:00Z", "2027-02-01T00:00:00Z"),
            ("@yearly", "2027-01-01T00:00:01Z", "2028-01-01T00:00:00Z"),
            ("@annually", "2027-01-01T00:00:01Z", "2028-01-01T00:00:00Z"),
        ];
        for (pattern, base, expected) in vectors {
            let parsed = js_parse_schedule_pattern(pattern, false)
                .unwrap_or_else(|()| panic!("parse {pattern}"))
                .unwrap_or_else(|| panic!("missing schedule {pattern}"));
            let JsSchedulePattern::Cron(schedule) = parsed else {
                panic!("not cron {pattern}");
            };
            let base =
                time::OffsetDateTime::parse(base, &time::format_description::well_known::Rfc3339)
                    .unwrap_or_else(|_| panic!("parse base {base}"));
            let next = schedule
                .next_after(base)
                .unwrap_or_else(|| panic!("next {pattern}"));
            assert_eq!(
                next.format(&time::format_description::well_known::Rfc3339)
                    .unwrap(),
                expected,
                "{pattern}"
            );
        }
        let impossible = js_parse_schedule_pattern("0 0 0 31 4 *", false)
            .expect("parse April 31")
            .expect("cron schedule");
        let JsSchedulePattern::Cron(impossible) = impossible else {
            panic!("April 31 not cron");
        };
        let base = time::OffsetDateTime::parse(
            "2027-01-01T00:00:00Z",
            &time::format_description::well_known::Rfc3339,
        )
        .unwrap();
        assert!(impossible.next_after(base).is_none());
        for invalid in ["0 0 0 * * 7", "60 * * * * *", "* * * * *", "*/0 * * * * *"] {
            assert!(
                js_parse_schedule_pattern(invalid, false).is_err(),
                "{invalid}"
            );
        }
        assert!(js_parse_schedule_pattern("@at 2027-01-01T00:00:00Z", true).is_err());
        assert!(js_parse_schedule_pattern("@every 2s", true).is_err());
        assert!(matches!(
            js_parse_schedule_pattern("0 0 * * * *", true),
            Ok(Some(JsSchedulePattern::Cron(_)))
        ));
    }
}
