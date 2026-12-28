use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs;
use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::time::Duration;
use x509_parser::extensions::GeneralName;

use crate::conf::{self, Value};
use crate::nkey;
use crate::subject::{filter_covers, is_valid_subject, subject_matches_filter};
use crate::tls::go_rdn_sequence_string;

/// Publish or subscribe permission lists for one user.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SubjectPermission {
    pub allow: Vec<String>,
    /// Upstream distinguishes a nil `Allow` slice (blanket allow) from an
    /// explicit empty list (deny all) for publish permissions. Subscribe
    /// permissions treat an empty allow list as no restriction in both cases.
    pub allow_specified: bool,
    pub deny: Vec<String>,
}

impl SubjectPermission {
    pub fn allows_publish(&self, subject: &str) -> bool {
        let mut allowed = !self.allow_specified
            || self
                .allow
                .iter()
                .any(|permission| subject_matches_filter(subject, permission));
        if allowed
            && self
                .deny
                .iter()
                .any(|permission| subject_matches_filter(subject, permission))
        {
            allowed = false;
        }
        allowed
    }

    pub fn allows_subscribe(&self, filter: &str) -> bool {
        self.allows_subscribe_with_queue(filter, None)
    }

    /// Upstream `canSubscribeInternal`: subscribe allow/deny entries may be
    /// queue-qualified (`"subject queue"`). A matching queue entry overrides
    /// the unqualified result when the subscription has a queue name.
    pub fn allows_subscribe_with_queue(&self, filter: &str, queue: Option<&str>) -> bool {
        let mut allowed = true;
        if !self.allow.is_empty() {
            let mut plain_match = false;
            let mut queue_patterns = Vec::new();
            for entry in &self.allow {
                let (subject, entry_queue) = permission_subject_and_queue(entry);
                if !filter_covers(subject, filter) {
                    continue;
                }
                if let Some(pattern) = entry_queue {
                    queue_patterns.push(pattern);
                } else {
                    plain_match = true;
                }
            }
            allowed = plain_match;
            if let Some(queue) = queue
                && !queue_patterns.is_empty()
            {
                allowed = queue_patterns
                    .iter()
                    .any(|pattern| queue_pattern_matches(pattern, queue));
            }
        }
        if allowed && !self.deny.is_empty() {
            let mut plain_match = false;
            let mut queue_patterns = Vec::new();
            for entry in &self.deny {
                let (subject, entry_queue) = permission_subject_and_queue(entry);
                if !filter_covers(subject, filter) {
                    continue;
                }
                if let Some(pattern) = entry_queue {
                    queue_patterns.push(pattern);
                } else {
                    plain_match = true;
                }
            }
            allowed = !plain_match;
            if allowed
                && let Some(queue) = queue
                && !queue_patterns.is_empty()
            {
                allowed = !queue_patterns
                    .iter()
                    .any(|pattern| queue_pattern_matches(pattern, queue));
            }
        }
        allowed
    }

    /// Delivery-time queue-aware deny (upstream `checkDenySub`): unqualified
    /// deny entries reject every delivery; queue-qualified entries only reject
    /// deliveries to matching queue subscriptions.
    pub fn denies_delivery_with_queue(&self, subject: &str, queue: Option<&str>) -> bool {
        let mut plain_match = false;
        let mut queue_patterns = Vec::new();
        for entry in &self.deny {
            let (pattern, entry_queue) = permission_subject_and_queue(entry);
            if !subject_matches_filter(subject, pattern) {
                continue;
            }
            if let Some(queue_pattern) = entry_queue {
                queue_patterns.push(queue_pattern);
            } else {
                plain_match = true;
            }
        }
        if plain_match {
            return true;
        }
        match queue {
            Some(queue) => queue_patterns
                .iter()
                .any(|pattern| queue_pattern_matches(pattern, queue)),
            None => false,
        }
    }
}

fn permission_subject_and_queue(entry: &str) -> (&str, Option<&str>) {
    let mut fields = entry.split_whitespace();
    match (fields.next(), fields.next()) {
        (Some(subject), Some(queue)) => (subject, Some(queue)),
        (Some(subject), None) => (subject, None),
        _ => (entry, None),
    }
}

fn queue_pattern_matches(pattern: &str, queue: &str) -> bool {
    pattern == queue || subject_matches_filter(queue, pattern)
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PermissionsConfig {
    pub publish: SubjectPermission,
    pub subscribe: SubjectPermission,
    /// Upstream `allow_responses`: dynamic reply-subject publish permission.
    pub allow_responses: Option<ResponsePermissionConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResponsePermissionConfig {
    /// Negative values mean unlimited, matching upstream `ResponsePermission`.
    pub max_msgs: i64,
    /// Zero means unlimited (used for upstream negative expirations).
    pub expires: Duration,
}

impl Default for ResponsePermissionConfig {
    fn default() -> Self {
        Self {
            max_msgs: 1,
            expires: Duration::from_secs(120),
        }
    }
}

impl PermissionsConfig {
    pub fn allows_publish(&self, subject: &str) -> bool {
        self.publish.allows_publish(subject)
    }

    pub fn allows_subscribe(&self, filter: &str) -> bool {
        self.subscribe.allows_subscribe(filter)
    }

    pub fn allows_subscribe_with_queue(&self, filter: &str, queue: Option<&str>) -> bool {
        self.subscribe.allows_subscribe_with_queue(filter, queue)
    }

    /// Delivery-time deny filter (upstream `checkDenySub`). An allowed
    /// wildcard subscription can still be denied when the concrete published
    /// subject matches a subscribe-deny permission.
    pub fn denies_delivery(&self, subject: &str) -> bool {
        self.subscribe.denies_delivery_with_queue(subject, None)
    }

    pub fn denies_delivery_with_queue(&self, subject: &str, queue: Option<&str>) -> bool {
        self.subscribe.denies_delivery_with_queue(subject, queue)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UserConfig {
    pub username: String,
    pub password: String,
    pub permissions: PermissionsConfig,
    /// Upstream `AllowedConnectionTypes`, normalized to uppercase names.
    /// Empty means every connection type is allowed.
    pub allowed_connection_types: Vec<String>,
}

/// Public user NKey (`U...`) configuration entry with its permissions.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NkeyUserConfig {
    pub nkey: String,
    pub permissions: PermissionsConfig,
    /// Upstream `AllowedConnectionTypes`, normalized to uppercase names.
    pub allowed_connection_types: Vec<String>,
}

const ALLOWED_CONNECTION_TYPES: [&str; 7] = [
    "STANDARD",
    "WEBSOCKET",
    "LEAFNODE",
    "LEAFNODE_WS",
    "MQTT",
    "MQTT_WS",
    "IN_PROCESS",
];

fn connection_type_allowed(allowed: &[String], is_websocket: bool) -> bool {
    allowed.is_empty()
        || allowed.iter().any(|kind| {
            kind == if is_websocket {
                "WEBSOCKET"
            } else {
                "STANDARD"
            }
        })
}

fn parse_allowed_connection_types(value: &Value) -> Result<Vec<String>, String> {
    let entries = match value {
        Value::String(text) => vec![text.clone()],
        Value::Array(values) => values
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| "allowed connection types entries must be strings".to_owned())
            })
            .collect::<Result<Vec<_>, _>>()?,
        _ => return Err("allowed connection types must be a string or array of strings".into()),
    };
    let mut allowed = Vec::new();
    for entry in entries {
        let kind = entry.to_ascii_uppercase();
        if !ALLOWED_CONNECTION_TYPES.contains(&kind.as_str()) {
            return Err(format!("invalid connection types [\"{entry}\"]"));
        }
        if !allowed.contains(&kind) {
            allowed.push(kind);
        }
    }
    Ok(allowed)
}

#[derive(Debug, Clone)]
pub struct TlsConfig {
    pub cert_file: PathBuf,
    pub key_file: PathBuf,
    pub ca_file: Option<PathBuf>,
    pub verify_client: bool,
    /// Upstream `verify: "optional"` (VerifyClientCertIfGiven).
    pub verify_optional: bool,
    /// Lowercase hex SHA256 fingerprints of DER SubjectPublicKeyInfo.
    pub pinned_certs: Vec<String>,
    /// `verify_and_map` enables certificate identity mapping from
    /// email/DNS/URI SANs to a configured user.
    pub map: bool,
    pub handshake_first: bool,
    /// Upstream `TLSHandshakeFirstFallback`: how long to wait for the TLS
    /// handshake before falling back to sending INFO first. Zero means the
    /// handshake is required before INFO.
    pub handshake_first_fallback: Duration,
    /// Upstream `tls.min_version`: None uses the TLS 1.2 floor (Go and rustls
    /// defaults); Some(Tls13) restricts the listener to TLS 1.3.
    pub min_version: Option<TlsMinVersion>,
    /// Upstream `tls.cipher_suites`: configured TLS 1.2 AEAD suites. Go ignores
    /// this list for TLS 1.3; the builder keeps rustls' TLS 1.3 suites fixed.
    pub cipher_suites: Option<Vec<TlsCipherSuite>>,
    /// Upstream `tls.allow_insecure_cipher_suites`. Parsed and validated; this
    /// subset's rustls backend accepts only the AEAD suites above.
    pub allow_insecure_cipher_suites: bool,
    pub timeout: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsMinVersion {
    Tls12,
    Tls13,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsCipherSuite {
    Tls13Aes128GcmSha256,
    Tls13Aes256GcmSha384,
    Tls13Chacha20Poly1305Sha256,
    EcdheEcdsaAes128GcmSha256,
    EcdheEcdsaAes256GcmSha384,
    EcdheEcdsaChacha20Poly1305Sha256,
    EcdheRsaAes128GcmSha256,
    EcdheRsaAes256GcmSha384,
    EcdheRsaChacha20Poly1305Sha256,
}

/// Upstream `write_timeout` policy for write-deadline handling.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WriteTimeoutPolicy {
    #[default]
    Default,
    Close,
    Retry,
}

impl WriteTimeoutPolicy {
    /// Upstream `WriteTimeoutPolicy.String`: empty for the default policy,
    /// which `Varz.WriteTimeout` omits via `omitempty`.
    pub const fn varz_name(self) -> Option<&'static str> {
        match self {
            Self::Default => None,
            Self::Close => Some("close"),
            Self::Retry => Some("retry"),
        }
    }

    /// CLIENT connections map the default policy to close when upstream
    /// snapshots the client's outbound write-timeout policy.
    pub const fn for_client(self) -> Self {
        match self {
            Self::Default => Self::Close,
            policy => policy,
        }
    }
}

/// WebSocket listener options for the supported upstream `websocket {}` subset.
#[derive(Debug, Clone)]
pub struct WebsocketConfig {
    /// Bind address. Upstream defaults to `0.0.0.0` when a websocket port is set.
    pub host: IpAddr,
    /// `0` disables the listener; `-1` asks the OS for an ephemeral port.
    pub port: i64,
    /// Plain `ws://` is allowed only when this is true and no TLS block is set.
    pub no_tls: bool,
    /// WebSocket listener-specific TLS configuration (`websocket { tls {} }`).
    pub tls: Option<TlsConfig>,
    /// Negotiate permessage-deflate when the client offers it.
    pub compression: bool,
    /// Zero means no explicit upgrade deadline, matching upstream.
    pub handshake_timeout: Duration,
    /// Non-zero overrides the server-wide PingInterval for WebSocket clients.
    pub ping_interval: Duration,
    /// Require a present Origin header to match the request Host.
    pub same_origin: bool,
    /// Absolute `http://` / `https://` origins accepted when Origin is present.
    pub allowed_origins: Vec<String>,
    /// Extra HTTP headers written into the 101 Switching Protocols response.
    pub headers: Vec<(String, String)>,
    /// WebSocket-only simple username override (`websocket.authorization.user`).
    pub username: Option<String>,
    /// WebSocket-only simple password override.
    pub password: Option<String>,
    /// WebSocket-only simple token override.
    pub token: Option<String>,
    /// Upstream `websocket.advertise`: host[:port] used by getConnectURLs for
    /// WebSocket connect URLs. This subset validates it at startup and
    /// projects it in `/varz`; standalone WS INFO does not publish connect_urls.
    pub advertise: Option<String>,
    /// WebSocket-only auth timeout; zero/None keeps the server-wide timeout.
    pub auth_timeout: Option<Duration>,
    /// WebSocket-only no-auth user (must exist in global users/nkeys).
    pub no_auth_user: Option<String>,
    /// Cookie names mapped to CONNECT JWT/user/pass/token when fields are empty.
    pub jwt_cookie: Option<String>,
    pub user_cookie: Option<String>,
    pub pass_cookie: Option<String>,
    pub token_cookie: Option<String>,
}

impl Default for WebsocketConfig {
    fn default() -> Self {
        Self {
            host: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            port: 0,
            no_tls: false,
            tls: None,
            compression: false,
            handshake_timeout: Duration::ZERO,
            ping_interval: Duration::ZERO,
            same_origin: false,
            allowed_origins: Vec::new(),
            headers: Vec::new(),
            username: None,
            password: None,
            token: None,
            advertise: None,
            auth_timeout: None,
            no_auth_user: None,
            jwt_cookie: None,
            user_cookie: None,
            pass_cookie: None,
            token_cookie: None,
        }
    }
}

impl WebsocketConfig {
    /// Upstream `wsConfigAuth`: username, token, or no_auth_user activates the
    /// WebSocket-specific authentication override.
    pub fn auth_override(&self) -> bool {
        [&self.username, &self.token, &self.no_auth_user]
            .into_iter()
            .any(|value| value.as_deref().is_some_and(|text| !text.is_empty()))
    }
}

/// Runtime options for the v0.3 authorization server.
///
/// Defaults follow `server/const.go` and `server/opts.go` in nats-server
/// v2.15.4: `0.0.0.0:4222`, 1 MiB payload, 4 KiB control line, 4 KiB CONNECT
/// line, 64K connections, unlimited subscriptions per connection, a 2 minute
/// ping interval, at most 2 outstanding pings, a 2 second auth timeout and
/// retention of the last 10,000 closed client records for `/connz`.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub addr: IpAddr,
    pub port: u16,
    pub server_name: Option<String>,
    pub max_payload: usize,
    /// Upstream `max_pending`: maximum pending outbound bytes per client
    /// (default 64 MiB; configured zero uses the default).
    pub max_pending: i64,
    /// Upstream `write_deadline`: maximum time for each outbound socket write
    /// (default 10s; configured zero uses the default).
    pub write_deadline: Duration,
    /// Upstream `write_timeout`: `default`, `close` or `retry`.
    pub write_timeout: WriteTimeoutPolicy,
    /// Upstream `no_fast_producer_stall`: drop delivery to a stalled target
    /// instead of blocking the producer.
    pub no_fast_producer_stall: bool,
    pub max_control_line: usize,
    pub max_connect_line: usize,
    /// Mirrors upstream `MaxConn`: a negative value rejects every client.
    pub max_connections: i64,
    /// Upstream `max_closed_clients`: number of closed client records kept for
    /// `/connz?state=closed` (default 10,000; a configured zero uses the default).
    pub max_closed_clients: usize,
    /// `None` means unlimited, matching upstream `MaxSubs == 0`.
    pub max_subscriptions: Option<usize>,
    pub ping_interval: Duration,
    pub max_pings_out: usize,
    pub username: Option<String>,
    pub password: Option<String>,
    pub auth_token: Option<String>,
    pub auth_timeout: Duration,
    /// Upstream `no_auth_user`: user assigned when no credentials are supplied.
    pub no_auth_user: Option<String>,
    /// Multiple users from the `authorization { users: [...] }` block.
    pub users: Vec<UserConfig>,
    /// Public NKey users from the same `users` array (`{ nkey: "U..." }`).
    pub nkey_users: Vec<NkeyUserConfig>,
    pub tls: Option<TlsConfig>,
    /// Upstream `allow_non_tls`: plaintext and TLS may share the TCP listener.
    pub allow_non_tls: bool,
    /// Optional WebSocket listener (`websocket { ... }` / `ws { ... }`).
    pub websocket: Option<WebsocketConfig>,
    /// HTTP monitoring port: 0 disables, -1 asks the OS for an ephemeral port.
    pub http_port: i64,
    /// In-memory JetStream Stream API and message store (v0.6 subset).
    pub jetstream: bool,
    /// Upstream `Options.FeatureFlags`: configured opt-in/opt-out values.
    /// Unknown flags are retained for parsing parity but ignored by `/varz`.
    pub feature_flags: HashMap<String, bool>,
    /// Upstream `Options.configDigest`: SHA-256 of the Go `encoding/json`
    /// encoding of the parsed configuration map. Empty when no config file
    /// was loaded.
    pub config_digest: String,
    /// Store directory from `--store_dir`, top-level `store_dir`/`storedir`,
    /// or the JetStream `store`/`store_dir`/`storedir` map fields. The subset
    /// store remains in memory/custom JSON; monitoring reflects `<dir>/jetstream`
    /// (or the default temporary path), matching nats-server.
    pub store_dir: Option<PathBuf>,
    /// Upstream `Options.NoJetStreamStrict` inverted (`strict`, default true).
    pub jetstream_strict: bool,
    /// Upstream `Options.SyncInterval` (default 2 minutes; `sync: always` keeps
    /// the default interval and sets `sync_always`).
    pub jetstream_sync_interval: Duration,
    /// Upstream `Options.SyncAlways`.
    pub jetstream_sync_always: bool,
    /// Upstream `Options.JetStreamDomain`.
    pub jetstream_domain: String,
    /// Upstream `Options.JetStreamMaxMemory` (`max_memory_store`); `None` keeps
    /// the dynamic default, `Some(0)` is an explicit zero limit.
    pub jetstream_max_memory: Option<i64>,
    /// Upstream `Options.JetStreamMaxStore` (`max_file_store`).
    pub jetstream_max_storage: Option<i64>,
    /// Upstream `JetStreamLimits.DefaultMaxConsumers` (default 1000).
    pub jetstream_default_max_consumers: i64,
    /// Upstream `JetStreamLimits` non-default fields (zero means omitted).
    pub jetstream_max_request_batch: i64,
    pub jetstream_max_ack_pending: i64,
    pub jetstream_max_ha_assets: i64,
    pub jetstream_max_duplicate_window: Duration,
    pub jetstream_max_batch_inflight_per_stream: i64,
    pub jetstream_max_batch_inflight_total: i64,
    pub jetstream_max_batch_size: i64,
    pub jetstream_max_batch_timeout: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            addr: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            port: 4222,
            server_name: None,
            max_payload: 1024 * 1024,
            max_pending: 64 * 1024 * 1024,
            write_deadline: Duration::from_secs(10),
            write_timeout: WriteTimeoutPolicy::Default,
            no_fast_producer_stall: false,
            max_control_line: 4096,
            max_connect_line: 4096,
            max_connections: 64 * 1024,
            max_closed_clients: 10_000,
            max_subscriptions: None,
            ping_interval: Duration::from_secs(120),
            max_pings_out: 2,
            username: None,
            password: None,
            auth_token: None,
            auth_timeout: Duration::from_secs(2),
            no_auth_user: None,
            users: Vec::new(),
            nkey_users: Vec::new(),
            tls: None,
            allow_non_tls: false,
            websocket: None,
            http_port: 0,
            jetstream: false,
            feature_flags: HashMap::new(),
            config_digest: String::new(),
            store_dir: None,
            jetstream_strict: true,
            jetstream_sync_interval: Duration::from_secs(120),
            jetstream_sync_always: false,
            jetstream_domain: String::new(),
            jetstream_max_memory: None,
            jetstream_max_storage: None,
            jetstream_default_max_consumers: 1000,
            jetstream_max_request_batch: 0,
            jetstream_max_ack_pending: 0,
            jetstream_max_ha_assets: 0,
            jetstream_max_duplicate_window: Duration::ZERO,
            jetstream_max_batch_inflight_per_stream: 0,
            jetstream_max_batch_inflight_total: 0,
            jetstream_max_batch_size: 0,
            jetstream_max_batch_timeout: Duration::ZERO,
        }
    }
}

fn nonempty(value: &Option<String>) -> Option<&str> {
    value.as_deref().filter(|candidate| !candidate.is_empty())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let length = left.len().max(right.len());
    let mut difference = left.len() ^ right.len();
    for index in 0..length {
        let a = left.get(index).copied().unwrap_or(0);
        let b = right.get(index).copied().unwrap_or(0);
        difference |= usize::from(a ^ b);
    }
    difference == 0
}

/// Upstream `isBcrypt`: `^\$2[abxy]\$\d{2}\$.*`. A matching stored password
/// or token is verified with bcrypt; all other values use the constant-time
/// plaintext comparison.
fn is_bcrypt_hash(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() >= 7
        && bytes[0] == b'$'
        && bytes[1] == b'2'
        && matches!(bytes[2], b'a' | b'b' | b'x' | b'y')
        && bytes[3] == b'$'
        && bytes[4].is_ascii_digit()
        && bytes[5].is_ascii_digit()
        && bytes[6] == b'$'
}

fn password_matches(stored: &str, supplied: &str) -> bool {
    if is_bcrypt_hash(stored) {
        bcrypt::verify(supplied, stored).unwrap_or(false)
    } else {
        constant_time_eq(stored.as_bytes(), supplied.as_bytes())
    }
}

fn expect_string(value: &Value, key: &str) -> Result<String, String> {
    value
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| format!("{key} must be a string"))
}

fn expect_i64(value: &Value, key: &str) -> Result<i64, String> {
    value
        .as_i64()
        .ok_or_else(|| format!("{key} must be an integer"))
}

fn expect_non_negative(value: &Value, key: &str) -> Result<usize, String> {
    let integer = expect_i64(value, key)?;
    usize::try_from(integer).map_err(|_| format!("{key} must be a non-negative integer"))
}

#[derive(Default)]
struct PendingUser {
    config: UserConfig,
    explicit_permissions: bool,
}

struct PendingNkeyUser {
    config: NkeyUserConfig,
    explicit_permissions: bool,
}

impl ServerConfig {
    /// Upstream `configureAuthorization` sets `auth_required` when simple
    /// auth fields or a users list are configured.
    pub fn auth_required(&self) -> bool {
        !self.users.is_empty()
            || !self.nkey_users.is_empty()
            || nonempty(&self.auth_token).is_some()
            || nonempty(&self.username).is_some()
    }

    /// True when INFO must carry a per-connection nonce challenge.
    pub fn requires_nonce(&self) -> bool {
        !self.nkey_users.is_empty()
    }

    /// Authenticate a client's CONNECT credentials.
    ///
    /// Returns the permissions snapshot assigned to the connection. Multi-user
    /// lookup uses the users map (later duplicate usernames win, like the Go
    /// map built by `buildNkeysAndUsersFromOptions`). If the user is not in a
    /// configured users list, simple token/user auth may still authorize it,
    /// mirroring upstream's fall-through order.
    pub fn authenticate(
        &self,
        username: Option<&str>,
        password: Option<&str>,
        token: Option<&str>,
    ) -> Option<PermissionsConfig> {
        let no_credentials = username.unwrap_or("").is_empty()
            && password.unwrap_or("").is_empty()
            && token.unwrap_or("").is_empty();
        if no_credentials {
            if let Some(name) = nonempty(&self.no_auth_user) {
                if let Some(user) = self.users.iter().rev().find(|user| user.username == name) {
                    return Some(user.permissions.clone());
                }
            }
        }
        if !self.users.is_empty() {
            if let Some(user) = self.users.iter().rev().find(|candidate| {
                constant_time_eq(
                    candidate.username.as_bytes(),
                    username.unwrap_or("").as_bytes(),
                )
            }) {
                return password_matches(&user.password, password.unwrap_or(""))
                    .then(|| user.permissions.clone());
            }
        }

        if let Some(expected) = nonempty(&self.auth_token) {
            return password_matches(expected, token.unwrap_or(""))
                .then(PermissionsConfig::default);
        }
        if let Some(expected_user) = nonempty(&self.username) {
            let user_ok =
                constant_time_eq(expected_user.as_bytes(), username.unwrap_or("").as_bytes());
            let expected_password = self.password.as_deref().unwrap_or("");
            let password_ok = password_matches(expected_password, password.unwrap_or(""));
            return (user_ok & password_ok).then(PermissionsConfig::default);
        }
        if self.users.is_empty() && nonempty(&self.auth_token).is_none() {
            return Some(PermissionsConfig::default());
        }
        None
    }

    /// Authenticate a CONNECT carrying username/password/token, NKey, JWT and
    /// signature fields. Returns the authorized identity and permissions.
    ///
    /// The implemented NKey subset mirrors upstream order: any non-empty JWT
    /// takes the unsupported operator/JWT path and fails; a non-empty NKey
    /// selects the configured public user key and verifies its signature over
    /// the INFO nonce unless it names `no_auth_user`; otherwise normal
    /// users/simple authentication is used.
    #[allow(clippy::too_many_arguments)]
    pub fn authenticate_connect(
        &self,
        username: Option<&str>,
        password: Option<&str>,
        token: Option<&str>,
        nkey_value: Option<&str>,
        signature: Option<&str>,
        jwt: Option<&str>,
        nonce: Option<&str>,
    ) -> Option<(Option<String>, PermissionsConfig)> {
        self.authenticate_connect_for_transport(
            username, password, token, nkey_value, signature, jwt, nonce, false,
        )
    }

    /// Same as `authenticate_connect`, with the client's transport so a
    /// user/nkey `allowed_connection_types` list can be enforced.
    #[allow(clippy::too_many_arguments)]
    pub fn authenticate_connect_for_transport(
        &self,
        username: Option<&str>,
        password: Option<&str>,
        token: Option<&str>,
        nkey_value: Option<&str>,
        signature: Option<&str>,
        jwt: Option<&str>,
        nonce: Option<&str>,
        is_websocket: bool,
    ) -> Option<(Option<String>, PermissionsConfig)> {
        if jwt.is_some_and(|value| !value.is_empty()) {
            return None;
        }
        let nkey_value = nkey_value.filter(|value| !value.is_empty());
        if !self.nkey_users.is_empty() {
            if let Some(value) = nkey_value {
                let user = self.nkey_users.iter().rev().find(|candidate| {
                    constant_time_eq(candidate.nkey.as_bytes(), value.as_bytes())
                })?;
                if !connection_type_allowed(&user.allowed_connection_types, is_websocket) {
                    return None;
                }
                let skip_signature = nonempty(&self.no_auth_user) == Some(value);
                if !skip_signature
                    && !nkey::verify_user_signature(
                        &user.nkey,
                        nonce.unwrap_or(""),
                        signature.unwrap_or(""),
                    )
                {
                    return None;
                }
                return Some((Some(user.nkey.clone()), user.permissions.clone()));
            }
            let no_credentials = username.unwrap_or("").is_empty()
                && password.unwrap_or("").is_empty()
                && token.unwrap_or("").is_empty();
            if no_credentials {
                if let Some(name) = nonempty(&self.no_auth_user) {
                    if let Some(user) = self
                        .nkey_users
                        .iter()
                        .rev()
                        .find(|candidate| candidate.nkey == name)
                    {
                        if !connection_type_allowed(&user.allowed_connection_types, is_websocket) {
                            return None;
                        }
                        return Some((Some(user.nkey.clone()), user.permissions.clone()));
                    }
                }
            }
            // With only NKey users configured there is no permissive fallback:
            // arbitrary username/password credentials must not authorize.
            if self.users.is_empty()
                && nonempty(&self.auth_token).is_none()
                && nonempty(&self.username).is_none()
            {
                return None;
            }
        }
        let permissions = self.authenticate(username, password, token)?;
        let authorized_user = self.authorized_user_name(username, password, token);
        if let Some(name) = authorized_user.as_deref() {
            if let Some(user) = self.users.iter().rev().find(|user| user.username == name) {
                if !connection_type_allowed(&user.allowed_connection_types, is_websocket) {
                    return None;
                }
            }
        }
        Some((authorized_user, permissions))
    }

    pub fn credentials_match(
        &self,
        username: Option<&str>,
        password: Option<&str>,
        token: Option<&str>,
    ) -> bool {
        self.authenticate(username, password, token).is_some()
    }

    /// Validate WebSocket-specific authentication options at listener start.
    pub fn validate_websocket_auth(&self) -> Result<(), String> {
        let Some(websocket) = self.websocket.as_ref() else {
            return Ok(());
        };
        if let Some(cookie) = nonempty(&websocket.jwt_cookie) {
            return Err(format!(
                "trusted operators or trusted keys configuration is required for JWT authentication via cookie {cookie:?}"
            ));
        }
        if !self.users.is_empty() || !self.nkey_users.is_empty() {
            if nonempty(&websocket.username).is_some() {
                return Err(
                    "websocket authentication username not compatible with presence of users/nkeys"
                        .into(),
                );
            }
            if nonempty(&websocket.token).is_some() {
                return Err(
                    "websocket authentication token not compatible with presence of users/nkeys"
                        .into(),
                );
            }
        }
        if let Some(name) = nonempty(&websocket.no_auth_user) {
            if self.users.is_empty() && self.nkey_users.is_empty() {
                return Err(format!(
                    "no_auth_user: \"{name}\" present, but users/nkeys are not defined"
                ));
            }
            if !self.users.iter().any(|user| user.username == name)
                && !self.nkey_users.iter().any(|user| user.nkey == name)
            {
                return Err(format!(
                    "no_auth_user: \"{name}\" not present as user or nkey in authorization block or account configuration"
                ));
            }
        }
        Ok(())
    }

    pub fn websocket_auth_required(&self, websocket: &WebsocketConfig) -> bool {
        self.auth_required() || websocket.auth_override()
    }

    /// Authenticate a WebSocket CONNECT after cookie fallback and the optional
    /// WebSocket-specific override of server-wide simple authentication.
    #[allow(clippy::too_many_arguments)]
    pub fn authenticate_websocket(
        &self,
        websocket: &WebsocketConfig,
        cookies: &HashMap<String, String>,
        username: Option<&str>,
        password: Option<&str>,
        token: Option<&str>,
        nkey_value: Option<&str>,
        signature: Option<&str>,
        jwt: Option<&str>,
        nonce: Option<&str>,
    ) -> Option<(Option<String>, PermissionsConfig)> {
        let cookie = |name: Option<&str>| {
            name.and_then(|name| cookies.get(name))
                .filter(|value| !value.is_empty())
                .cloned()
        };
        let username = username
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .or_else(|| cookie(websocket.user_cookie.as_deref()));
        let password = password
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .or_else(|| cookie(websocket.pass_cookie.as_deref()));
        let token = token
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .or_else(|| cookie(websocket.token_cookie.as_deref()));
        let jwt = jwt
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .or_else(|| cookie(websocket.jwt_cookie.as_deref()));

        let mut effective = self.clone();
        if websocket.auth_override() {
            effective.username = nonempty(&websocket.username).map(str::to_owned);
            effective.password = websocket.password.clone();
            effective.auth_token = nonempty(&websocket.token).map(str::to_owned);
            effective.no_auth_user = nonempty(&websocket.no_auth_user).map(str::to_owned);
        }
        effective.authenticate_connect_for_transport(
            username.as_deref(),
            password.as_deref(),
            token.as_deref(),
            nkey_value,
            signature,
            jwt.as_deref(),
            nonce,
            true,
        )
    }

    pub fn tls_map_enabled(&self, is_websocket: bool) -> bool {
        if is_websocket {
            self.websocket
                .as_ref()
                .and_then(|websocket| websocket.tls.as_ref())
                .is_some_and(|tls| tls.map)
        } else {
            self.tls.as_ref().is_some_and(|tls| tls.map)
        }
    }

    /// Map a verified client certificate to a configured user using the
    /// upstream order: email SAN, DNS SAN, URI SAN, then the subject string.
    /// LDAP DN equality/reordering is not implemented; exact SAN identities
    /// and the RFC2253 subject string are supported.
    pub fn authenticate_tls_map(
        &self,
        certificate_der: &[u8],
        is_websocket: bool,
    ) -> Option<(Option<String>, PermissionsConfig)> {
        if self.users.is_empty() {
            return None;
        }
        let (_, certificate) = x509_parser::parse_x509_certificate(certificate_der).ok()?;
        let mut emails = Vec::new();
        let mut dns_names = Vec::new();
        let mut uris = Vec::new();
        if let Ok(Some(san)) = certificate.subject_alternative_name() {
            for name in &san.value.general_names {
                match name {
                    GeneralName::RFC822Name(email) => emails.push(*email),
                    GeneralName::DNSName(dns) => dns_names.push(*dns),
                    GeneralName::URI(uri) => uris.push(*uri),
                    _ => {}
                }
            }
        }
        let subject = go_rdn_sequence_string(certificate.subject());
        for identity in emails
            .into_iter()
            .chain(dns_names)
            .chain(uris)
            .chain(std::iter::once(subject.as_str()))
        {
            if let Some(user) = self
                .users
                .iter()
                .rev()
                .find(|user| user.username == identity)
            {
                if connection_type_allowed(&user.allowed_connection_types, is_websocket) {
                    return Some((Some(user.username.clone()), user.permissions.clone()));
                }
            }
        }
        None
    }

    /// Username exposed by `/connz?auth=1` for the authenticated connection.
    /// Only users-list/simple username matches produce a value; token auth and
    /// unauthenticated connections have no authorized username.
    pub fn authorized_user_name(
        &self,
        username: Option<&str>,
        password: Option<&str>,
        token: Option<&str>,
    ) -> Option<String> {
        self.authenticate(username, password, token)?;
        let no_credentials = username.unwrap_or("").is_empty()
            && password.unwrap_or("").is_empty()
            && token.unwrap_or("").is_empty();
        if no_credentials {
            if let Some(name) = nonempty(&self.no_auth_user) {
                if let Some(user) = self.users.iter().rev().find(|user| user.username == name) {
                    return Some(user.username.clone());
                }
            }
        }
        if !self.users.is_empty() {
            if let Some(user) = self.users.iter().rev().find(|candidate| {
                constant_time_eq(
                    candidate.username.as_bytes(),
                    username.unwrap_or("").as_bytes(),
                )
            }) {
                if password_matches(&user.password, password.unwrap_or("")) {
                    return Some(user.username.clone());
                }
            }
        }
        if let Some(expected) = nonempty(&self.auth_token) {
            if !token.unwrap_or("").is_empty() && password_matches(expected, token.unwrap_or("")) {
                return Some(if username.unwrap_or("").is_empty() {
                    // Upstream getRawAuthUser redacts token credentials.
                    "[REDACTED]".to_owned()
                } else {
                    username.unwrap_or("").to_owned()
                });
            }
        }
        if let Some(expected_user) = nonempty(&self.username) {
            let user_ok =
                constant_time_eq(expected_user.as_bytes(), username.unwrap_or("").as_bytes());
            let password_ok = password_matches(
                self.password.as_deref().unwrap_or(""),
                password.unwrap_or(""),
            );
            if user_ok && password_ok {
                return Some(expected_user.to_owned());
            }
        }
        None
    }

    fn apply_authorization(&mut self, value: &Value) -> Result<(), String> {
        let entries = value
            .as_map()
            .ok_or_else(|| "authorization must be a map/block".to_owned())?;
        let mut pending_users: Vec<PendingUser> = Vec::new();
        let mut pending_nkeys: Vec<PendingNkeyUser> = Vec::new();
        let mut default_permissions: Option<PermissionsConfig> = None;
        for (key, value) in entries {
            match key.to_ascii_lowercase().as_str() {
                "user" | "username" => self.username = Some(expect_string(value, key)?),
                "pass" | "password" => self.password = Some(expect_string(value, key)?),
                "token" => self.auth_token = Some(expect_string(value, key)?),
                "timeout" => {
                    let duration = match value {
                        Value::Int(seconds) => seconds
                            .to_owned()
                            .try_into()
                            .ok()
                            .map(|seconds: u64| Duration::from_secs(seconds))
                            .ok_or_else(|| {
                                "authorization.timeout must be non-negative".to_owned()
                            })?,
                        Value::Float(seconds) => {
                            if !seconds.is_finite() || *seconds < 0.0 {
                                return Err("authorization.timeout must be non-negative".into());
                            }
                            Duration::try_from_secs_f64(*seconds)
                                .map_err(|_| "authorization.timeout is out of range".to_owned())?
                        }
                        Value::String(text) => parse_duration(text).ok_or_else(|| {
                            "authorization.timeout is not a valid duration".to_owned()
                        })?,
                        _ => return Err("authorization.timeout must be seconds or duration".into()),
                    };
                    self.auth_timeout = duration;
                }
                "users" => {
                    (pending_users, pending_nkeys) = self.parse_users(value)?;
                }
                "default_permission" | "default_permissions" | "permissions" => {
                    default_permissions = Some(parse_permissions(value)?);
                }
                _ => {
                    return Err(format!(
                        "unsupported authorization key {key:?} (supported subset: user, password, token, timeout, users, default permissions)"
                    ));
                }
            }
        }
        if let Some(default) = default_permissions {
            for user in &mut pending_users {
                if !user.explicit_permissions {
                    user.config.permissions = default.clone();
                }
            }
            for user in &mut pending_nkeys {
                if !user.explicit_permissions {
                    user.config.permissions = default.clone();
                }
            }
        }
        for (index, user) in pending_nkeys.iter().enumerate() {
            if pending_nkeys[..index]
                .iter()
                .any(|previous| previous.config.nkey == user.config.nkey)
            {
                return Err(format!("Duplicate nkey {:?} detected", user.config.nkey));
            }
        }
        self.users = pending_users.into_iter().map(|user| user.config).collect();
        self.nkey_users = pending_nkeys.into_iter().map(|user| user.config).collect();
        Ok(())
    }

    fn parse_users(
        &self,
        value: &Value,
    ) -> Result<(Vec<PendingUser>, Vec<PendingNkeyUser>), String> {
        let entries = value
            .as_array()
            .ok_or_else(|| "authorization.users must be an array".to_owned())?;
        let mut users = Vec::with_capacity(entries.len());
        let mut nkeys = Vec::new();
        for (index, entry) in entries.iter().enumerate() {
            let fields = entry
                .as_map()
                .ok_or_else(|| format!("users[{index}] must be a map/object"))?;
            let mut user = UserConfig::default();
            let mut nkey_value: Option<String> = None;
            let mut explicit_permissions = false;
            for (key, field_value) in fields {
                match key.to_ascii_lowercase().as_str() {
                    "user" | "username" => user.username = expect_string(field_value, key)?,
                    "pass" | "password" => user.password = expect_string(field_value, key)?,
                    "nkey" => nkey_value = Some(expect_string(field_value, key)?),
                    "permission" | "permissions" | "authorization" => {
                        user.permissions = parse_permissions(field_value)?;
                        explicit_permissions = true;
                    }
                    "allowed_connection_types" | "connection_types" | "clients" => {
                        user.allowed_connection_types =
                            parse_allowed_connection_types(field_value)?;
                    }
                    "proxy_required" => {
                        return Err(format!(
                            "users[{index}].{key} is not supported by this implementation"
                        ));
                    }
                    _ => {
                        return Err(format!("unknown field {key:?} in users[{index}]"));
                    }
                }
            }
            if let Some(nkey_value) = nkey_value {
                if !user.username.is_empty() || !user.password.is_empty() {
                    return Err("Nkey users do not take usernames or passwords".into());
                }
                if !nkey::is_valid_user_public_key(&nkey_value) {
                    return Err("Not a valid public nkey for a user".into());
                }
                nkeys.push(PendingNkeyUser {
                    config: NkeyUserConfig {
                        nkey: nkey_value,
                        permissions: user.permissions,
                        allowed_connection_types: user.allowed_connection_types,
                    },
                    explicit_permissions,
                });
                continue;
            }
            if user.username.is_empty() {
                return Err(format!("users[{index}] requires a non-empty user"));
            }
            users.push(PendingUser {
                config: user,
                explicit_permissions,
            });
        }
        Ok((users, nkeys))
    }

    /// Load the v0.3 configuration subset: top-level scalars plus an optional
    /// `authorization` block containing simple auth, timeout, users and
    /// publish/subscribe allow/deny lists.
    pub fn apply_config_text(&mut self, text: &str) -> Result<(), String> {
        let root = conf::parse(text)?;
        let entries = root
            .as_map()
            .ok_or_else(|| "configuration root must be a map".to_owned())?;
        for (key, value) in entries {
            match key.to_ascii_lowercase().as_str() {
                "host" | "net" => {
                    let text = expect_string(value, key)?;
                    self.addr = text
                        .parse::<IpAddr>()
                        .map_err(|_| format!("{key} must be an IP address, got {text:?}"))?;
                }
                "port" => {
                    let port = expect_i64(value, key)?;
                    self.port = match port {
                        -1 => 0,
                        0 => 4222,
                        port @ 1..=65535 => port as u16,
                        _ => return Err(format!("{key} must be -1 or 0..=65535")),
                    };
                }
                "server_name" => self.server_name = Some(expect_string(value, key)?),
                "max_payload" => self.max_payload = expect_non_negative(value, key)?,
                "max_pending" => {
                    let limit = expect_i64(value, key)?;
                    self.max_pending = if limit == 0 { 64 * 1024 * 1024 } else { limit };
                }
                "write_deadline" => {
                    let duration = match value {
                        Value::String(text) => parse_duration(text)
                            .ok_or_else(|| "write_deadline is not a valid duration".to_owned())?,
                        Value::Int(seconds) => {
                            let seconds = u64::try_from(*seconds)
                                .map_err(|_| "write_deadline must be non-negative".to_owned())?;
                            Duration::from_secs(seconds)
                        }
                        Value::Float(seconds) => {
                            if !seconds.is_finite() || *seconds < 0.0 {
                                return Err("write_deadline must be non-negative".into());
                            }
                            Duration::try_from_secs_f64(*seconds)
                                .map_err(|_| "write_deadline is out of range".to_owned())?
                        }
                        _ => {
                            return Err(
                                "write_deadline must be a duration string or integer seconds"
                                    .into(),
                            );
                        }
                    };
                    self.write_deadline = if duration.is_zero() {
                        Duration::from_secs(10)
                    } else {
                        duration
                    };
                }
                "write_timeout" => {
                    let policy = match value {
                        Value::String(text) => match text.as_str() {
                            "default" => WriteTimeoutPolicy::Default,
                            "close" => WriteTimeoutPolicy::Close,
                            "retry" => WriteTimeoutPolicy::Retry,
                            _ => {
                                return Err(
                                    "write_timeout must be 'default', 'close' or 'retry'".into()
                                );
                            }
                        },
                        _ => {
                            return Err(
                                "write_timeout must be 'default', 'close' or 'retry'".into()
                            );
                        }
                    };
                    self.write_timeout = policy;
                }
                "no_fast_producer_stall" => match value {
                    Value::Bool(flag) => self.no_fast_producer_stall = *flag,
                    _ => return Err("no_fast_producer_stall must be a boolean".into()),
                },
                "max_control_line" => {
                    self.max_control_line = expect_non_negative(value, key)?;
                }
                "max_connect_line" => self.max_connect_line = expect_non_negative(value, key)?,
                "max_connections" | "max_conn" => {
                    let limit = expect_i64(value, key)?;
                    // Upstream parser maps a configured 0 to -1 (reject all).
                    self.max_connections = if limit == 0 { -1 } else { limit };
                }
                "max_closed_clients" => {
                    let limit = expect_non_negative(value, key)?;
                    // Upstream `setDefaults` replaces a configured zero with
                    // DEFAULT_MAX_CLOSED_CLIENTS (10,000).
                    self.max_closed_clients = if limit == 0 { 10_000 } else { limit };
                }
                "max_subscriptions" | "max_subs" => {
                    let limit = expect_non_negative(value, key)?;
                    self.max_subscriptions = (limit > 0).then_some(limit);
                }
                "ping_interval" => {
                    let duration = match value {
                        Value::String(text) => parse_duration(text)
                            .ok_or_else(|| "ping_interval is not a valid duration".to_owned())?,
                        Value::Int(seconds) => {
                            let seconds = u64::try_from(*seconds)
                                .map_err(|_| "ping_interval must be non-negative".to_owned())?;
                            Duration::from_secs(seconds)
                        }
                        _ => {
                            return Err(
                                "ping_interval must be a duration string or integer seconds".into(),
                            );
                        }
                    };
                    self.ping_interval = if duration.is_zero() {
                        Duration::from_secs(120)
                    } else {
                        duration
                    };
                }
                "ping_max" => {
                    let limit = expect_non_negative(value, key)?;
                    self.max_pings_out = if limit == 0 { 2 } else { limit };
                }
                "authorization" => self.apply_authorization(value)?,
                "no_auth_user" => self.no_auth_user = Some(expect_string(value, key)?),
                "allow_non_tls" => match value {
                    Value::Bool(flag) => self.allow_non_tls = *flag,
                    _ => return Err("allow_non_tls must be a boolean".into()),
                },
                "tls" => self.tls = Some(parse_tls_block(value)?),
                "websocket" | "ws" => self.websocket = Some(parse_websocket_block(value)?),
                "http_port" | "monitor_port" => {
                    let Value::Int(port) = value else {
                        return Err(format!("{key} must be an integer"));
                    };
                    if *port < -1 || *port > u16::MAX as i64 {
                        return Err(format!("{key} must be -1..65535"));
                    }
                    self.http_port = *port;
                }
                "store_dir" | "storedir" => {
                    let text = expect_string(value, key)?;
                    if self.store_dir.is_some() {
                        return Err("Duplicate 'store_dir' configuration".into());
                    }
                    self.store_dir = (!text.is_empty()).then(|| PathBuf::from(text));
                }
                "jetstream" => {
                    self.apply_jetstream_config(value)?;
                }
                "feature_flags" => {
                    let Value::Map(entries) = value else {
                        return Err(format!(
                            "error parsing feature flags: unsupported type {}",
                            go_config_type(value)
                        ));
                    };
                    for (flag, value) in entries {
                        let Value::Bool(enabled) = value else {
                            return Err(format!(
                                "error parsing feature flag {flag:?}: expected bool, got {}",
                                go_config_type(value)
                            ));
                        };
                        self.feature_flags
                            .insert(flag.to_ascii_lowercase(), *enabled);
                    }
                }
                _ => {
                    return Err(format!(
                        "unsupported configuration key {key:?} (not in this implementation's supported subset)"
                    ));
                }
            }
        }
        if let Some(name) = nonempty(&self.no_auth_user) {
            if self.users.is_empty() && self.nkey_users.is_empty() {
                return Err(format!(
                    "no_auth_user: \"{name}\" present, but users/nkeys are not defined"
                ));
            }
            if !self.users.iter().any(|user| user.username == name)
                && !self.nkey_users.iter().any(|user| user.nkey == name)
            {
                return Err(format!(
                    "no_auth_user: \"{name}\" not present as user or nkey in authorization block or account configuration"
                ));
            }
        }
        Ok(())
    }

    fn apply_jetstream_config(&mut self, value: &Value) -> Result<(), String> {
        match value {
            Value::Bool(enabled) => {
                self.jetstream = *enabled;
            }
            Value::String(text) => {
                self.jetstream = match text.to_ascii_lowercase().as_str() {
                    "enabled" | "enable" => true,
                    "disabled" | "disable" => false,
                    _ => {
                        return Err(format!(
                            "Expected 'enabled' or 'disabled' for string value, got '{text}'"
                        ));
                    }
                };
            }
            Value::Map(entries) => {
                let mut enabled = true;
                for (key, value) in entries {
                    match key.to_ascii_lowercase().as_str() {
                        "store" | "store_dir" | "storedir" => {
                            let text = expect_string(value, key)?;
                            if self.store_dir.is_some() {
                                return Err("Duplicate 'store_dir' configuration".into());
                            }
                            self.store_dir = (!text.is_empty()).then(|| PathBuf::from(text));
                        }
                        "enable" | "enabled" => {
                            let Value::Bool(flag) = value else {
                                return Err(format!(
                                    "Expected 'true' or 'false' for bool value, got '{}'",
                                    config_value_text(value)
                                ));
                            };
                            enabled = *flag;
                        }
                        "strict" => {
                            let Value::Bool(flag) = value else {
                                return Err(format!(
                                    "Expected 'true' or 'false' for bool value, got '{}'",
                                    config_value_text(value)
                                ));
                            };
                            self.jetstream_strict = *flag;
                        }
                        "sync" | "sync_interval" => match value {
                            Value::String(text) if text.eq_ignore_ascii_case("always") => {
                                self.jetstream_sync_interval = Duration::from_secs(120);
                                self.jetstream_sync_always = true;
                            }
                            Value::String(text) => {
                                self.jetstream_sync_interval =
                                    parse_duration(text).ok_or_else(|| {
                                        format!("error parsing {key}: invalid duration {text:?}")
                                    })?;
                            }
                            Value::Int(seconds) => {
                                let seconds = u64::try_from(*seconds).map_err(|_| {
                                    format!("{key} must be a non-negative duration")
                                })?;
                                self.jetstream_sync_interval = Duration::from_secs(seconds);
                            }
                            _ => {
                                return Err(format!(
                                    "{key} must be a duration string or integer seconds"
                                ));
                            }
                        },
                        "max_memory_store" | "max_mem_store" | "max_mem" => {
                            self.jetstream_max_memory = Some(parse_storage_size(value, key)?);
                        }
                        "max_file_store" | "max_file" => {
                            self.jetstream_max_storage = Some(parse_storage_size(value, key)?);
                        }
                        "domain" => {
                            self.jetstream_domain = expect_string(value, key)?;
                        }
                        "limits" => {
                            self.apply_jetstream_limits(value)?;
                        }
                        _ => {
                            return Err(format!(
                                "unsupported jetstream configuration key {key:?} (not in this implementation's supported subset)"
                            ));
                        }
                    }
                }
                self.jetstream = enabled;
            }
            _ => {
                return Err(format!(
                    "Expected map, bool or string to define JetStream, got {}",
                    go_config_type(value)
                ));
            }
        }
        Ok(())
    }

    fn apply_jetstream_limits(&mut self, value: &Value) -> Result<(), String> {
        let Value::Map(entries) = value else {
            return Err(format!(
                "Expected a map to define JetStreamLimits, got {}",
                go_config_type(value)
            ));
        };
        // Upstream parseJetStreamLimits resets JSLimitOpts before applying the
        // map; setDefaults then restores the default consumer limit.
        self.jetstream_max_request_batch = 0;
        self.jetstream_max_ack_pending = 0;
        self.jetstream_max_ha_assets = 0;
        self.jetstream_max_duplicate_window = Duration::ZERO;
        self.jetstream_max_batch_inflight_per_stream = 0;
        self.jetstream_max_batch_inflight_total = 0;
        self.jetstream_max_batch_size = 0;
        self.jetstream_max_batch_timeout = Duration::ZERO;
        self.jetstream_default_max_consumers = 1000;
        for (key, value) in entries {
            match key.to_ascii_lowercase().as_str() {
                "max_request_batch" => {
                    self.jetstream_max_request_batch = expect_i64(value, key)?;
                }
                "max_ack_pending" => {
                    self.jetstream_max_ack_pending = expect_i64(value, key)?;
                }
                "max_ha_assets" => {
                    self.jetstream_max_ha_assets = expect_i64(value, key)?;
                }
                "duplicate_window" => {
                    self.jetstream_max_duplicate_window = parse_limit_duration(value, key)?;
                }
                "default_max_consumers" => {
                    let limit = expect_i64(value, key)?;
                    self.jetstream_default_max_consumers = if limit == 0 { 1000 } else { limit };
                }
                "batch" => self.apply_jetstream_batch_limits(value)?,
                _ => {
                    return Err(format!(
                        "unsupported jetstream limits configuration key {key:?} (not in this implementation's supported subset)"
                    ));
                }
            }
        }
        Ok(())
    }

    fn apply_jetstream_batch_limits(&mut self, value: &Value) -> Result<(), String> {
        let Value::Map(entries) = value else {
            return Err(format!(
                "Expected a map to define batch limits, got {}",
                go_config_type(value)
            ));
        };
        for (key, value) in entries {
            match key.to_ascii_lowercase().as_str() {
                "max_inflight_per_stream" => {
                    self.jetstream_max_batch_inflight_per_stream = expect_i64(value, key)?;
                }
                "max_inflight_total" => {
                    self.jetstream_max_batch_inflight_total = expect_i64(value, key)?;
                }
                "max_msgs" => {
                    self.jetstream_max_batch_size = expect_i64(value, key)?;
                }
                "timeout" => {
                    self.jetstream_max_batch_timeout = parse_limit_duration(value, key)?;
                }
                _ => {
                    return Err(format!(
                        "unsupported jetstream batch limits configuration key {key:?} (not in this implementation's supported subset)"
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn load_config_file(&mut self, path: &Path) -> io::Result<()> {
        let text = fs::read_to_string(path)?;
        self.apply_config_text(&text)
            .map_err(|message| io::Error::new(io::ErrorKind::InvalidData, message))?;
        let root = conf::parse(&text)
            .map_err(|message| io::Error::new(io::ErrorKind::InvalidData, message))?;
        self.config_digest = config_digest_for_value(&root);
        Ok(())
    }
}

fn go_json_escape(value: &str, output: &mut String) {
    for character in value.chars() {
        match character {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            '<' => output.push_str("\\u003c"),
            '>' => output.push_str("\\u003e"),
            '&' => output.push_str("\\u0026"),
            '\u{2028}' => output.push_str("\\u2028"),
            '\u{2029}' => output.push_str("\\u2029"),
            character if (character as u32) < 0x20 => {
                output.push_str(&format!("\\u{:04x}", character as u32));
            }
            character => output.push(character),
        }
    }
}

fn append_go_canonical_json(value: &Value, output: &mut String) {
    match value {
        Value::String(value) => {
            output.push('"');
            go_json_escape(value, output);
            output.push('"');
        }
        Value::Int(value) => output.push_str(&value.to_string()),
        Value::Float(value) => {
            if !value.is_finite() {
                output.push_str("null");
            } else if *value == 0.0 {
                output.push('0');
            } else if value.fract() == 0.0 && value.abs() < 1e21 {
                output.push_str(&format!("{value:.0}"));
            } else {
                output.push_str(&serde_json::to_string(value).unwrap_or_else(|_| "null".into()));
            }
        }
        Value::Bool(value) => output.push_str(if *value { "true" } else { "false" }),
        Value::Array(values) => {
            output.push('[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                append_go_canonical_json(value, output);
            }
            output.push(']');
        }
        Value::Map(entries) => {
            let mut values = std::collections::BTreeMap::new();
            for (key, value) in entries {
                values.insert(key.clone(), value);
            }
            output.push('{');
            for (index, (key, value)) in values.iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                output.push('"');
                go_json_escape(key, output);
                output.push_str("\":");
                append_go_canonical_json(value, output);
            }
            output.push('}');
        }
    }
}

/// Mirrors `conf.configDigest` in nats-server v2.15.4: the parsed config map
/// keeps the keys' original case, is marshaled with Go's `encoding/json` map
/// ordering and HTML escaping, followed by the encoder's trailing newline,
/// then SHA-256. `Options.processConfigFile` lowercases keys only afterwards.
fn config_digest_for_value(value: &Value) -> String {
    let mut output = String::new();
    append_go_canonical_json(value, &mut output);
    output.push('\n');
    let digest = Sha256::digest(output.as_bytes());
    format!("sha256:{digest:x}")
}

fn go_config_type(value: &Value) -> &'static str {
    match value {
        Value::String(_) => "string",
        Value::Int(_) => "int64",
        Value::Float(_) => "float64",
        Value::Bool(_) => "bool",
        Value::Array(_) => "[]interface {}",
        Value::Map(_) => "map[string]interface {}",
    }
}

fn config_value_text(value: &Value) -> String {
    match value {
        Value::String(value) => value.clone(),
        Value::Int(value) => value.to_string(),
        Value::Float(value) => value.to_string(),
        Value::Bool(value) => value.to_string(),
        Value::Array(_) | Value::Map(_) => go_config_type(value).to_owned(),
    }
}

fn parse_storage_size(value: &Value, field: &str) -> Result<i64, String> {
    let size = match value {
        Value::Int(size) => *size,
        Value::String(text) if text.is_empty() => 0,
        Value::String(text) => {
            let suffix = text.chars().last().expect("non-empty storage size string");
            let prefix = &text[..text.len() - suffix.len_utf8()];
            let shift = match suffix {
                'K' => 10,
                'M' => 20,
                'G' => 30,
                'T' => 40,
                _ => {
                    return Err(format!(
                        "{field} sizes defined as strings must end in K, M, G, T"
                    ));
                }
            };
            let number: i64 = prefix
                .parse()
                .map_err(|_| format!("{field} must be a parseable size"))?;
            1i64.checked_shl(shift)
                .and_then(|multiplier| number.checked_mul(multiplier))
                .ok_or_else(|| format!("{field} size overflows int64"))?
        }
        _ => return Err(format!("{field} must be int64 or string")),
    };
    Ok(size)
}

fn parse_limit_duration(value: &Value, field: &str) -> Result<Duration, String> {
    let Value::String(text) = value else {
        return Err(format!("error parsing {field}: expected duration string"));
    };
    parse_duration(text).ok_or_else(|| format!("error parsing {field}: invalid duration {text:?}"))
}

fn parse_tls_block(value: &Value) -> Result<TlsConfig, String> {
    let entries = value
        .as_map()
        .ok_or_else(|| "tls must be a map/block".to_owned())?;
    let mut cert_file: Option<PathBuf> = None;
    let mut key_file: Option<PathBuf> = None;
    let mut ca_file: Option<PathBuf> = None;
    let mut verify_client = false;
    let mut verify_optional = false;
    let mut pinned_certs = Vec::new();
    let mut map = false;
    let mut handshake_first = false;
    let mut handshake_first_fallback = Duration::ZERO;
    let mut min_version = None;
    let mut cipher_suites = None;
    let mut allow_insecure_cipher_suites = false;
    let mut insecure_ciphers = Vec::new();
    let mut unsupported_secure_ciphers = Vec::new();
    let mut timeout = Duration::from_secs(2);
    for (key, value) in entries {
        match key.to_ascii_lowercase().as_str() {
            "cert_file" => cert_file = Some(PathBuf::from(expect_string(value, key)?)),
            "key_file" => key_file = Some(PathBuf::from(expect_string(value, key)?)),
            "ca_file" => ca_file = Some(PathBuf::from(expect_string(value, key)?)),
            "verify" => match value {
                Value::Bool(flag) => verify_client = *flag,
                Value::String(text) if text.eq_ignore_ascii_case("optional") => {
                    verify_optional = true;
                    verify_client = false;
                }
                _ => {
                    return Err("tls.verify must be a boolean or \"optional\"".into());
                }
            },
            "verify_and_map" => {
                let Value::Bool(flag) = value else {
                    return Err("tls.verify_and_map must be a boolean".into());
                };
                map = *flag;
                if *flag {
                    verify_client = true;
                }
            }
            "pinned_certs" => {
                let Value::Array(values) = value else {
                    return Err(
                        "tls.pinned_certs must be a list of hex-encoded sha256 of DER encoded SubjectPublicKeyInfo"
                            .into(),
                    );
                };
                let mut pins = Vec::new();
                for value in values {
                    let text = value
                        .as_str()
                        .ok_or_else(|| "tls.pinned_certs entries must be strings".to_owned())?;
                    let pin = text.to_ascii_lowercase();
                    if pin.len() != 64 || !pin.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                        return Err(format!(
                            "tls.pinned_certs key {pin} does not look like hex-encoded sha256 of DER encoded SubjectPublicKeyInfo"
                        ));
                    }
                    if !pins.contains(&pin) {
                        pins.push(pin);
                    }
                }
                pinned_certs = pins;
            }
            "timeout" => {
                let duration = match value {
                    Value::Int(seconds) => {
                        let seconds = u64::try_from(*seconds)
                            .map_err(|_| "tls.timeout must be non-negative".to_owned())?;
                        Duration::from_secs(seconds)
                    }
                    Value::Float(seconds) => {
                        if !seconds.is_finite() || *seconds < 0.0 {
                            return Err("tls.timeout must be non-negative".into());
                        }
                        Duration::try_from_secs_f64(*seconds)
                            .map_err(|_| "tls.timeout is out of range".to_owned())?
                    }
                    Value::String(text) => parse_duration(text)
                        .ok_or_else(|| "tls.timeout is not a valid duration".to_owned())?,
                    _ => return Err("tls.timeout must be seconds or a duration".into()),
                };
                timeout = if duration.is_zero() {
                    Duration::from_secs(2)
                } else {
                    duration
                };
            }
            "handshake_first" | "first" | "immediate" => {
                handshake_first_fallback = Duration::ZERO;
                match value {
                    Value::Bool(flag) => handshake_first = *flag,
                    Value::String(text) => {
                        let lowered = text.to_ascii_lowercase();
                        match lowered.as_str() {
                            "true" | "on" => handshake_first = true,
                            "false" | "off" => handshake_first = false,
                            "auto" | "auto_fallback" => {
                                handshake_first = true;
                                handshake_first_fallback = Duration::from_millis(50);
                            }
                            _ => {
                                let (negative, unsigned) = match lowered.strip_prefix('-') {
                                    Some(rest) => (true, rest),
                                    None => (false, lowered.strip_prefix('+').unwrap_or(&lowered)),
                                };
                                match parse_duration(unsigned) {
                                    Some(duration) => {
                                        handshake_first = true;
                                        // Upstream stores the duration as-is and
                                        // only applies a fallback when it is > 0.
                                        handshake_first_fallback =
                                            if negative { Duration::ZERO } else { duration };
                                    }
                                    None => {
                                        return Err(format!(
                                            "tls.handshake_first value {text:?} is invalid"
                                        ));
                                    }
                                }
                            }
                        }
                    }
                    _ => {
                        return Err("tls.handshake_first should be a boolean or a string".into());
                    }
                }
            }
            "min_version" => {
                let Value::String(text) = value else {
                    return Err(format!("tls.min_version must be a string, got {value:?}"));
                };
                min_version = match text.as_str() {
                    "1.2" => Some(TlsMinVersion::Tls12),
                    "1.3" => Some(TlsMinVersion::Tls13),
                    "1.0" | "1.1" => {
                        return Err(format!("tls.min_version unsupported TLS version: {text}"));
                    }
                    _ => return Err(format!("tls.min_version unknown version: {text}")),
                };
            }
            "allow_insecure_cipher_suites" => {
                let Value::Bool(flag) = value else {
                    return Err(
                        "error parsing tls config, expected 'allow_insecure_cipher_suites' to be a boolean"
                            .into(),
                    );
                };
                allow_insecure_cipher_suites = *flag;
            }
            "cipher_suites" => {
                let Value::Array(values) = value else {
                    return Err("error parsing tls config, 'cipher_suites' must be a list".into());
                };
                if values.is_empty() {
                    return Err("error parsing tls config, 'cipher_suites' cannot be empty".into());
                }
                let mut suites = Vec::new();
                for entry in values {
                    let name = entry.as_str().ok_or_else(|| {
                        "error parsing tls config, 'cipher_suites' entries must be strings"
                            .to_owned()
                    })?;
                    if let Some(suite) = tls_cipher_suite_from_name(name) {
                        if !suites.contains(&suite) {
                            suites.push(suite);
                        }
                    } else if is_known_insecure_cipher(name) {
                        insecure_ciphers.push(name.to_owned());
                    } else if is_known_unsupported_secure_cipher(name) {
                        unsupported_secure_ciphers.push(name.to_owned());
                    } else {
                        return Err(format!("unrecognized cipher {name}"));
                    }
                }
                cipher_suites = Some(suites);
            }
            _ => {
                return Err(format!(
                    "unsupported tls key {key:?} (supported subset: cert_file, key_file, ca_file, verify, verify_and_map, pinned_certs, timeout, handshake_first, min_version, cipher_suites, allow_insecure_cipher_suites)"
                ));
            }
        }
    }
    if map {
        verify_client = true;
    }
    if verify_client && verify_optional {
        return Err(
            "cannot enable both required and optional client certificate verification".into(),
        );
    }
    if !allow_insecure_cipher_suites && !insecure_ciphers.is_empty() {
        return Err(format!(
            "insecure cipher suites configured without 'allow_insecure_cipher_suites' option set: {}",
            insecure_ciphers.join(", ")
        ));
    }
    if !unsupported_secure_ciphers.is_empty() || !insecure_ciphers.is_empty() {
        let mut names = unsupported_secure_ciphers;
        names.extend(insecure_ciphers);
        return Err(format!(
            "tls.cipher_suites entries are not supported by the rustls backend in this subset: {}",
            names.join(", ")
        ));
    }
    Ok(TlsConfig {
        cert_file: cert_file.ok_or_else(|| "tls block requires cert_file".to_owned())?,
        key_file: key_file.ok_or_else(|| "tls block requires key_file".to_owned())?,
        ca_file,
        verify_client,
        verify_optional,
        pinned_certs,
        map,
        handshake_first,
        handshake_first_fallback,
        min_version,
        cipher_suites,
        allow_insecure_cipher_suites,
        timeout,
    })
}

fn tls_cipher_suite_from_name(name: &str) -> Option<TlsCipherSuite> {
    Some(match name {
        "TLS_AES_128_GCM_SHA256" => TlsCipherSuite::Tls13Aes128GcmSha256,
        "TLS_AES_256_GCM_SHA384" => TlsCipherSuite::Tls13Aes256GcmSha384,
        "TLS_CHACHA20_POLY1305_SHA256" => TlsCipherSuite::Tls13Chacha20Poly1305Sha256,
        "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256" => TlsCipherSuite::EcdheEcdsaAes128GcmSha256,
        "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384" => TlsCipherSuite::EcdheEcdsaAes256GcmSha384,
        "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256" => {
            TlsCipherSuite::EcdheEcdsaChacha20Poly1305Sha256
        }
        "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256" => TlsCipherSuite::EcdheRsaAes128GcmSha256,
        "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384" => TlsCipherSuite::EcdheRsaAes256GcmSha384,
        "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256" => {
            TlsCipherSuite::EcdheRsaChacha20Poly1305Sha256
        }
        _ => return None,
    })
}

fn is_known_unsupported_secure_cipher(name: &str) -> bool {
    matches!(
        name,
        "TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA"
            | "TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA"
            | "TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA"
            | "TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA"
    )
}

fn is_known_insecure_cipher(name: &str) -> bool {
    matches!(
        name,
        "TLS_RSA_WITH_RC4_128_SHA"
            | "TLS_RSA_WITH_3DES_EDE_CBC_SHA"
            | "TLS_RSA_WITH_AES_128_CBC_SHA"
            | "TLS_RSA_WITH_AES_256_CBC_SHA"
            | "TLS_RSA_WITH_AES_128_CBC_SHA256"
            | "TLS_RSA_WITH_AES_128_GCM_SHA256"
            | "TLS_RSA_WITH_AES_256_GCM_SHA384"
            | "TLS_ECDHE_ECDSA_WITH_RC4_128_SHA"
            | "TLS_ECDHE_RSA_WITH_RC4_128_SHA"
            | "TLS_ECDHE_RSA_WITH_3DES_EDE_CBC_SHA"
            | "TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA256"
            | "TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256"
    )
}

fn parse_websocket_block(value: &Value) -> Result<WebsocketConfig, String> {
    let entries = value
        .as_map()
        .ok_or_else(|| "websocket must be a map/block".to_owned())?;
    let mut websocket = WebsocketConfig::default();
    for (key, value) in entries {
        match key.to_ascii_lowercase().as_str() {
            "host" | "net" => {
                let text = expect_string(value, key)?;
                websocket.host = text
                    .parse::<IpAddr>()
                    .map_err(|_| format!("websocket.{key} must be an IP address, got {text:?}"))?;
            }
            "port" => {
                let port = expect_i64(value, key)?;
                if !(-1..=u16::MAX as i64).contains(&port) {
                    return Err("websocket.port must be -1 or 0..=65535".into());
                }
                websocket.port = port;
            }
            "no_tls" => match value {
                Value::Bool(flag) => websocket.no_tls = *flag,
                _ => return Err("websocket.no_tls must be a boolean".into()),
            },
            "tls" => websocket.tls = Some(parse_tls_block(value)?),
            "advertise" => websocket.advertise = Some(expect_string(value, key)?),
            "compress" | "compression" => match value {
                Value::Bool(flag) => websocket.compression = *flag,
                _ => return Err("websocket.compression must be a boolean".into()),
            },
            "handshake_timeout" => match value {
                Value::Int(seconds) => {
                    let seconds = u64::try_from(*seconds).map_err(|_| {
                        "websocket.handshake_timeout must be non-negative".to_owned()
                    })?;
                    websocket.handshake_timeout = Duration::from_secs(seconds);
                }
                Value::String(text) => {
                    let duration = parse_duration(text).ok_or_else(|| {
                        "websocket.handshake_timeout is not a valid duration".to_owned()
                    })?;
                    websocket.handshake_timeout = duration;
                }
                _ => {
                    return Err(
                        "websocket.handshake_timeout must be a duration string or integer seconds"
                            .into(),
                    );
                }
            },
            "ping_interval" => match value {
                Value::Int(seconds) => {
                    let seconds = u64::try_from(*seconds)
                        .map_err(|_| "websocket.ping_interval must be non-negative".to_owned())?;
                    websocket.ping_interval = Duration::from_secs(seconds);
                }
                Value::String(text) => {
                    let duration = parse_duration(text).ok_or_else(|| {
                        "websocket.ping_interval is not a valid duration".to_owned()
                    })?;
                    websocket.ping_interval = duration;
                }
                _ => {
                    return Err(
                        "websocket.ping_interval must be a duration string or integer seconds"
                            .into(),
                    );
                }
            },
            "same_origin" => match value {
                Value::Bool(flag) => websocket.same_origin = *flag,
                _ => return Err("websocket.same_origin must be a boolean".into()),
            },
            "allowed_origins" | "allowed_origin" | "allow_origins" | "allow_origin" | "origins"
            | "origin" => {
                websocket.allowed_origins = match value {
                    Value::String(origin) => vec![origin.clone()],
                    Value::Array(values) => values
                        .iter()
                        .map(|value| {
                            value.as_str().map(str::to_owned).ok_or_else(|| {
                                "websocket.allowed_origins entries must be strings".to_owned()
                            })
                        })
                        .collect::<Result<Vec<_>, _>>()?,
                    _ => {
                        return Err(
                            "websocket.allowed_origins must be a string or array of strings".into(),
                        );
                    }
                };
            }
            "headers" => {
                let entries = value
                    .as_map()
                    .ok_or_else(|| "websocket.headers must be a map/object".to_owned())?;
                let mut headers: Vec<(String, String)> = Vec::new();
                for (name, value) in entries {
                    let value = expect_string(value, name)?;
                    if let Some(existing) = headers
                        .iter_mut()
                        .find(|(candidate, _)| candidate.eq_ignore_ascii_case(name))
                    {
                        existing.1 = value;
                    } else {
                        headers.push((name.clone(), value));
                    }
                }
                websocket.headers = headers;
            }
            "authorization" | "authentication" => {
                parse_websocket_auth(value, &mut websocket)?;
            }
            "no_auth_user" => websocket.no_auth_user = Some(expect_string(value, key)?),
            "jwt_cookie" => websocket.jwt_cookie = Some(expect_string(value, key)?),
            "user_cookie" => websocket.user_cookie = Some(expect_string(value, key)?),
            "pass_cookie" => websocket.pass_cookie = Some(expect_string(value, key)?),
            "token_cookie" => websocket.token_cookie = Some(expect_string(value, key)?),
            _ => {
                return Err(format!(
                    "unsupported websocket key {key:?} (supported subset: host/net, port, no_tls, tls, advertise, compression, handshake_timeout, ping_interval, same_origin, allowed_origins, headers, authorization/authentication, no_auth_user, jwt_cookie, user_cookie, pass_cookie, token_cookie)"
                ));
            }
        }
    }
    Ok(websocket)
}

fn parse_websocket_auth(value: &Value, websocket: &mut WebsocketConfig) -> Result<(), String> {
    let entries = value
        .as_map()
        .ok_or_else(|| "websocket.authorization must be a map/block".to_owned())?;
    for (key, value) in entries {
        match key.to_ascii_lowercase().as_str() {
            "user" | "username" => websocket.username = Some(expect_string(value, key)?),
            "pass" | "password" => websocket.password = Some(expect_string(value, key)?),
            "token" => websocket.token = Some(expect_string(value, key)?),
            "timeout" => {
                let duration = match value {
                    Value::Int(seconds) => u64::try_from(*seconds)
                        .map(Duration::from_secs)
                        .map_err(|_| {
                            "websocket.authorization.timeout must be non-negative".to_owned()
                        })?,
                    Value::Float(seconds) => {
                        if !seconds.is_finite() || *seconds < 0.0 {
                            return Err(
                                "websocket.authorization.timeout must be non-negative".into()
                            );
                        }
                        Duration::try_from_secs_f64(*seconds).map_err(|_| {
                            "websocket.authorization.timeout is out of range".to_owned()
                        })?
                    }
                    // Upstream parseSimpleAuth leaves its default 1 second for
                    // non-numeric timeout values.
                    _ => Duration::from_secs(1),
                };
                websocket.auth_timeout = Some(duration);
            }
            _ => {
                return Err(format!("unknown field {key:?} in websocket authorization"));
            }
        }
    }
    Ok(())
}

fn parse_permissions(value: &Value) -> Result<PermissionsConfig, String> {
    let entries = value
        .as_map()
        .ok_or_else(|| "permissions must be a map/object".to_owned())?;
    let mut permissions = PermissionsConfig::default();
    for (key, value) in entries {
        match key.to_ascii_lowercase().as_str() {
            "pub" | "publish" | "import" => {
                permissions.publish = parse_subject_permission(value, false)?;
            }
            "sub" | "subscribe" | "export" => {
                permissions.subscribe = parse_subject_permission(value, true)?;
            }
            "publish_allow_responses" | "allow_responses" => {
                permissions.allow_responses = parse_allow_responses(value)?;
            }
            _ => {
                return Err(format!(
                    "unsupported permission key {key:?} (only publish/subscribe allow/deny and allow_responses are supported)"
                ));
            }
        }
    }
    if permissions.allow_responses.is_some() && !permissions.publish.allow_specified {
        // Upstream turns a nil publish allow list into an explicit empty list
        // when allow_responses is enabled, denying ordinary publishes while
        // still granting dynamic replies.
        permissions.publish.allow_specified = true;
        permissions.publish.allow.clear();
    }
    Ok(permissions)
}

fn parse_allow_responses(value: &Value) -> Result<Option<ResponsePermissionConfig>, String> {
    match value {
        Value::Bool(flag) => Ok(flag.then(ResponsePermissionConfig::default)),
        Value::Map(entries) => {
            let mut response = ResponsePermissionConfig::default();
            for (key, value) in entries {
                match key.to_ascii_lowercase().as_str() {
                    "max" | "max_msgs" | "max_messages" | "max_responses" => match value {
                        Value::Int(max) => {
                            if *max != 0 {
                                response.max_msgs = *max;
                            }
                        }
                        _ => {
                            return Err(
                                "allow_responses.max must be an integer (max/max_msgs/max_messages/max_responses)"
                                    .into(),
                            );
                        }
                    },
                    "expires" | "expiration" | "ttl" => {
                        let Value::String(text) = value else {
                            return Err(
                                "allow_responses.expires must be a duration string (expires/expiration/ttl)"
                                    .into(),
                            );
                        };
                        let (negative, unsigned) = match text.strip_prefix('-') {
                            Some(rest) => (true, rest),
                            None => (false, text.strip_prefix('+').unwrap_or(text)),
                        };
                        let Some(duration) = parse_duration(unsigned) else {
                            return Err(format!(
                                "allow_responses.expires is not a valid duration: {text:?}"
                            ));
                        };
                        if !duration.is_zero() {
                            // Upstream stores a negative duration and its
                            // response check ignores non-positive TTLs, which
                            // makes them unlimited. Zero keeps the default.
                            response.expires = if negative { Duration::ZERO } else { duration };
                        }
                    }
                    _ => {
                        return Err(format!(
                            "unknown allow_responses field {key:?} (only max/expires are supported)"
                        ));
                    }
                }
            }
            Ok(Some(response))
        }
        _ => Err("allow_responses must be a boolean or a map".into()),
    }
}

fn parse_subject_permission(value: &Value, allow_queue: bool) -> Result<SubjectPermission, String> {
    match value {
        Value::String(subject) => Ok(SubjectPermission {
            allow: validate_permission_subjects(vec![subject.clone()], allow_queue)?,
            allow_specified: true,
            deny: Vec::new(),
        }),
        Value::Array(_) => Ok(SubjectPermission {
            allow: parse_subjects(value, allow_queue)?,
            allow_specified: true,
            deny: Vec::new(),
        }),
        Value::Map(entries) => {
            let mut permission = SubjectPermission::default();
            for (key, value) in entries {
                match key.to_ascii_lowercase().as_str() {
                    "allow" => {
                        permission.allow = parse_subjects(value, allow_queue)?;
                        permission.allow_specified = true;
                    }
                    "deny" => permission.deny = parse_subjects(value, allow_queue)?,
                    _ => {
                        return Err(format!(
                            "unknown subject permission field {key:?}; only allow/deny are supported"
                        ));
                    }
                }
            }
            Ok(permission)
        }
        _ => Err("permission must be a subject string, array, or allow/deny object".into()),
    }
}

fn parse_subjects(value: &Value, allow_queue: bool) -> Result<Vec<String>, String> {
    match value {
        Value::String(subject) => validate_permission_subjects(vec![subject.clone()], allow_queue),
        Value::Array(items) => {
            let mut subjects = Vec::with_capacity(items.len());
            for item in items {
                subjects.push(
                    item.as_str()
                        .ok_or_else(|| {
                            "permission subject array entries must be strings".to_owned()
                        })?
                        .to_owned(),
                );
            }
            validate_permission_subjects(subjects, allow_queue)
        }
        _ => Err("permission subjects must be a string or array of strings".into()),
    }
}

fn validate_permission_subjects(
    subjects: Vec<String>,
    allow_queue: bool,
) -> Result<Vec<String>, String> {
    for subject in &subjects {
        if is_valid_subject(subject) {
            continue;
        }
        if allow_queue {
            let fields: Vec<&str> = subject.split_whitespace().collect();
            if fields.len() == 2 && is_valid_subject(fields[0]) && is_valid_subject(fields[1]) {
                continue;
            }
            if fields.len() != 2 {
                return Err(format!("subject {subject:?} is not a valid subject"));
            }
            if !is_valid_subject(fields[0]) {
                return Err(format!("subject {:?} is not a valid subject", fields[0]));
            }
            return Err(format!("queue {:?} is not a valid queue", fields[1]));
        }
        return Err(format!("subject {subject:?} is not a valid subject"));
    }
    Ok(subjects)
}

/// Parse Go duration syntax (for example `"120ms"`, `"1h2m"` or `"1.5s"`).
///
/// Fractional units are accepted like `time.ParseDuration`; sub-nanosecond
/// digits are truncated because `Duration` cannot represent them. Signs are
/// handled by callers where an upstream option permits them.
fn parse_duration(value: &str) -> Option<Duration> {
    if value.is_empty() {
        return None;
    }
    if value == "0" {
        return Some(Duration::ZERO);
    }
    let bytes = value.as_bytes();
    let mut index = 0;
    let mut total_nanos: u128 = 0;
    while index < bytes.len() {
        let integer_start = index;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
        let integer_digits = &value[integer_start..index];
        let mut fraction_value: u128 = 0;
        let mut fraction_scale: u128 = 1;
        let mut has_fraction = false;
        if index < bytes.len() && bytes[index] == b'.' {
            index += 1;
            let fraction_start = index;
            while index < bytes.len() && bytes[index].is_ascii_digit() {
                index += 1;
            }
            let fraction_digits = &value[fraction_start..index];
            if integer_digits.is_empty() && fraction_digits.is_empty() {
                return None;
            }
            has_fraction = true;
            for digit in fraction_digits.bytes().take(9) {
                fraction_value = fraction_value * 10 + u128::from(digit - b'0');
                fraction_scale *= 10;
            }
        } else if integer_digits.is_empty() {
            return None;
        }
        let unit_start = index;
        while index < bytes.len() && !bytes[index].is_ascii_digit() && bytes[index] != b'.' {
            index += 1;
        }
        let unit = &value[unit_start..index];
        let multiplier: u128 = match unit {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60 * 1_000_000_000,
            "h" => 60 * 60 * 1_000_000_000,
            _ => return None,
        };
        let integer: u128 = if integer_digits.is_empty() {
            0
        } else {
            integer_digits.parse().ok()?
        };
        let mut nanos = integer.checked_mul(multiplier)?;
        if has_fraction {
            nanos = nanos.checked_add(fraction_value.checked_mul(multiplier)? / fraction_scale)?;
        }
        total_nanos = total_nanos.checked_add(nanos)?;
    }
    let seconds = u64::try_from(total_nanos / 1_000_000_000).ok()?;
    let nanos = u32::try_from(total_nanos % 1_000_000_000).ok()?;
    Some(Duration::new(seconds, nanos))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_upstream_governance_values() {
        let config = ServerConfig::default();
        assert_eq!(config.max_pending, 64 * 1024 * 1024);
        assert_eq!(config.write_deadline, Duration::from_secs(10));
        assert_eq!(config.write_timeout, WriteTimeoutPolicy::Default);
        assert_eq!(WriteTimeoutPolicy::Default.varz_name(), None);
        assert_eq!(WriteTimeoutPolicy::Close.varz_name(), Some("close"));
        assert_eq!(WriteTimeoutPolicy::Retry.varz_name(), Some("retry"));
        assert_eq!(
            WriteTimeoutPolicy::Default.for_client(),
            WriteTimeoutPolicy::Close
        );
        assert_eq!(config.max_connections, 65_536);
        assert_eq!(config.max_closed_clients, 10_000);
        assert_eq!(config.max_subscriptions, None);
        assert_eq!(config.ping_interval, Duration::from_secs(120));
        assert_eq!(config.max_pings_out, 2);
        assert_eq!(config.auth_timeout, Duration::from_secs(2));
        assert!(!config.auth_required());
        assert!(config.users.is_empty());
    }

    #[test]
    fn config_file_subset_parses_scalars_and_authorization_blocks() {
        let mut config = ServerConfig::default();
        config
            .apply_config_text(
                r#"
                # comment
                host: "127.0.0.1"
                port: 14222 // random test port
                server_name: "cfg"
                max_connections: 3
                max_closed_clients: 2
                max_subscriptions: 2
                ping_interval: "120ms"
                ping_max: 4
                max_payload: 2048
                max_pending: 4096
                write_deadline: "250ms"
                write_timeout: "retry"
                max_control_line: 8192
                max_connect_line: 32768
                allow_non_tls: true
                authorization {
                    timeout: "250ms"
                    users: [
                        { user: "alice", password: "secret", permissions: {
                            publish: { allow: ["pub.*", "req.>"], deny: ["pub.secret"] }
                            subscribe: ["sub.*", "inbox.>"]
                        } }
                        { user: "bob", password: "hunter2" }
                    ]
                }
                "#,
            )
            .unwrap();
        assert_eq!(config.addr, IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!(config.port, 14222);
        assert_eq!(config.server_name.as_deref(), Some("cfg"));
        assert_eq!(config.max_connections, 3);
        assert_eq!(config.max_closed_clients, 2);
        assert_eq!(config.max_subscriptions, Some(2));
        assert_eq!(config.ping_interval, Duration::from_millis(120));
        assert_eq!(config.max_pings_out, 4);
        assert_eq!(config.max_payload, 2048);
        assert_eq!(config.max_pending, 4096);
        assert_eq!(config.write_deadline, Duration::from_millis(250));
        assert_eq!(config.write_timeout, WriteTimeoutPolicy::Retry);
        assert_eq!(config.max_control_line, 8192);
        assert_eq!(config.max_connect_line, 32768);
        assert!(config.allow_non_tls);
        assert_eq!(config.auth_timeout, Duration::from_millis(250));
        assert_eq!(config.users.len(), 2);
        assert_eq!(config.users[0].username, "alice");
        assert_eq!(
            config.users[0].permissions.publish.allow,
            vec!["pub.*", "req.>"]
        );
        assert_eq!(config.users[0].permissions.publish.deny, vec!["pub.secret"]);
        assert_eq!(
            config.users[0].permissions.subscribe.allow,
            vec!["sub.*", "inbox.>"]
        );
        assert!(config.users[1].permissions.publish.allow.is_empty());
        assert!(config.auth_required());
    }

    #[test]
    fn zero_values_follow_upstream_normalization() {
        let mut config = ServerConfig::default();
        config
            .apply_config_text(
                "max_connections: 0\nmax_closed_clients: 0\nmax_pending: 0\nwrite_deadline: \"0s\"\nmax_subscriptions: 0\nping_interval: \"0s\"\nping_max: 0\n",
            )
            .unwrap();
        assert_eq!(config.max_connections, -1);
        assert_eq!(config.max_closed_clients, 10_000);
        assert_eq!(config.max_pending, 64 * 1024 * 1024);
        assert_eq!(config.write_deadline, Duration::from_secs(10));
        assert_eq!(config.max_subscriptions, None);
        assert_eq!(config.ping_interval, Duration::from_secs(120));
        assert_eq!(config.max_pings_out, 2);

        let mut seconds = ServerConfig::default();
        seconds
            .apply_config_text("ping_interval: 3\nwrite_deadline: 3\n")
            .unwrap();
        assert_eq!(seconds.ping_interval, Duration::from_secs(3));
        assert_eq!(seconds.write_deadline, Duration::from_secs(3));

        let mut close = ServerConfig::default();
        close
            .apply_config_text("write_timeout: \"close\"\n")
            .unwrap();
        assert_eq!(close.write_timeout, WriteTimeoutPolicy::Close);
        close
            .apply_config_text("write_timeout: \"default\"\n")
            .unwrap();
        assert_eq!(close.write_timeout, WriteTimeoutPolicy::Default);
    }

    #[test]
    fn unsupported_features_and_invalid_permissions_fail_loudly() {
        let mut config = ServerConfig::default();
        assert!(config.apply_config_text("websocket: true\n").is_err());
        let mut jetstream = ServerConfig::default();
        jetstream.apply_config_text("jetstream: true\n").unwrap();
        assert!(jetstream.jetstream);
        assert!(
            config
                .apply_config_text("ping_interval: \"bad\"\n")
                .is_err()
        );
        assert_eq!(
            config
                .apply_config_text("write_deadline: \"bad\"\n")
                .unwrap_err(),
            "write_deadline is not a valid duration"
        );
        assert_eq!(
            config
                .apply_config_text("write_deadline: -1\n")
                .unwrap_err(),
            "write_deadline must be non-negative"
        );
        assert_eq!(
            config
                .apply_config_text("write_deadline: []\n")
                .unwrap_err(),
            "write_deadline must be a duration string or integer seconds"
        );
        assert_eq!(
            config
                .apply_config_text("write_timeout: \"bogus\"\n")
                .unwrap_err(),
            "write_timeout must be 'default', 'close' or 'retry'"
        );
        assert_eq!(
            config
                .apply_config_text("write_timeout: true\n")
                .unwrap_err(),
            "write_timeout must be 'default', 'close' or 'retry'"
        );
        assert!(
            config
                .apply_config_text(
                    "authorization { users: [ { user: a, permissions: { publish: { allow: [\"bad..subject\"] } } } ] }"
                )
                .is_err()
        );
        assert!(
            config
                .apply_config_text(
                    "authorization { users: [ { user: a, permissions: { allow_responses: \"yes\" } } ] }"
                )
                .is_err()
        );
        assert!(
            config
                .apply_config_text("authorization { users: [ { password: \"x\" } ] }")
                .is_err()
        );
    }

    #[test]
    fn jetstream_enablement_and_store_dir_forms_parse() {
        let mut map = ServerConfig::default();
        map.apply_config_text("jetstream { store_dir: \"/tmp/js-map\" }\n")
            .unwrap();
        assert!(map.jetstream);
        assert_eq!(map.store_dir.as_deref(), Some(Path::new("/tmp/js-map")));

        let mut alias = ServerConfig::default();
        alias
            .apply_config_text("jetstream {\n  enabled: true\n  store: \"/tmp/js-alias\"\n}\n")
            .unwrap();
        assert!(alias.jetstream);
        assert_eq!(alias.store_dir.as_deref(), Some(Path::new("/tmp/js-alias")));

        let mut top_level = ServerConfig::default();
        top_level
            .apply_config_text("store_dir: \"/tmp/js-top\"\njetstream: true\n")
            .unwrap();
        assert!(top_level.jetstream);
        assert_eq!(
            top_level.store_dir.as_deref(),
            Some(Path::new("/tmp/js-top"))
        );

        let mut string_on = ServerConfig::default();
        string_on
            .apply_config_text("storedir: \"/tmp/js-string\"\njetstream: \"enabled\"\n")
            .unwrap();
        assert!(string_on.jetstream);
        assert_eq!(
            string_on.store_dir.as_deref(),
            Some(Path::new("/tmp/js-string"))
        );

        let mut string_aliases = ServerConfig::default();
        string_aliases
            .apply_config_text("jetstream: \"enable\"\n")
            .unwrap();
        assert!(string_aliases.jetstream);
        string_aliases
            .apply_config_text("jetstream: \"disable\"\n")
            .unwrap();
        assert!(!string_aliases.jetstream);

        let mut disabled = ServerConfig::default();
        disabled
            .apply_config_text("store_dir: \"/tmp/js-off\"\njetstream { enabled: false }\n")
            .unwrap();
        assert!(!disabled.jetstream);
        assert_eq!(
            disabled.store_dir.as_deref(),
            Some(Path::new("/tmp/js-off"))
        );

        let mut string_off = ServerConfig::default();
        string_off
            .apply_config_text("jetstream: \"disabled\"\n")
            .unwrap();
        assert!(!string_off.jetstream);

        let mut empty_store = ServerConfig::default();
        empty_store
            .apply_config_text(
                "store_dir: \"\"\njetstream { store_dir: \"/tmp/js-after-empty\" }\n",
            )
            .unwrap();
        assert_eq!(
            empty_store.store_dir.as_deref(),
            Some(Path::new("/tmp/js-after-empty"))
        );

        let mut duplicate = ServerConfig::default();
        assert_eq!(
            duplicate
                .apply_config_text(
                    "store_dir: \"/tmp/js-first\"\njetstream { store_dir: \"/tmp/js-second\" }\n",
                )
                .unwrap_err(),
            "Duplicate 'store_dir' configuration"
        );

        let mut bad_string = ServerConfig::default();
        assert_eq!(
            bad_string
                .apply_config_text("jetstream: \"maybe\"\n")
                .unwrap_err(),
            "Expected 'enabled' or 'disabled' for string value, got 'maybe'"
        );

        let mut bad_type = ServerConfig::default();
        assert_eq!(
            bad_type.apply_config_text("jetstream: 1\n").unwrap_err(),
            "Expected map, bool or string to define JetStream, got int64"
        );

        let mut bad_bool = ServerConfig::default();
        assert_eq!(
            bad_bool
                .apply_config_text("jetstream { enabled: \"yes\" }\n")
                .unwrap_err(),
            "Expected 'true' or 'false' for bool value, got 'yes'"
        );

        let mut unsupported = ServerConfig::default();
        let error = unsupported
            .apply_config_text("jetstream { unique_tag: \"x\" }\n")
            .unwrap_err();
        assert!(
            error.starts_with("unsupported jetstream configuration key \"unique_tag\""),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn jetstream_runtime_fields_and_limits_parse() {
        let mut overrides = ServerConfig::default();
        overrides
            .apply_config_text(
                r#"jetstream {
                    store_dir: "/tmp/js-s87"
                    strict: false
                    sync_interval: "5s"
                    max_memory_store: "1G"
                    max_file_store: "2G"
                    domain: "S87DOMAIN"
                    limits { default_max_consumers: 17 }
                }
"#,
            )
            .unwrap();
        assert!(!overrides.jetstream_strict);
        assert_eq!(overrides.jetstream_sync_interval, Duration::from_secs(5));
        assert!(!overrides.jetstream_sync_always);
        assert_eq!(overrides.jetstream_max_memory, Some(1 << 30));
        assert_eq!(overrides.jetstream_max_storage, Some(2 << 30));
        assert_eq!(overrides.jetstream_domain, "S87DOMAIN");
        assert_eq!(overrides.jetstream_default_max_consumers, 17);

        let mut aliases = ServerConfig::default();
        aliases
            .apply_config_text(
                r#"jetstream {
                    max_mem: 1024
                    max_file: "1T"
                    sync: "always"
                    limits { default_max_consumers: 0 }
                }
"#,
            )
            .unwrap();
        assert_eq!(aliases.jetstream_max_memory, Some(1024));
        assert_eq!(aliases.jetstream_max_storage, Some(1 << 40));
        assert!(aliases.jetstream_sync_always);
        assert_eq!(aliases.jetstream_sync_interval, Duration::from_secs(120));
        assert_eq!(aliases.jetstream_default_max_consumers, 1000);

        let mut zeroes = ServerConfig::default();
        zeroes
            .apply_config_text(
                r#"jetstream {
                    sync: 7
                    max_memory_store: 0
                    max_file_store: 0
                    limits { default_max_consumers: -1 }
                }
"#,
            )
            .unwrap();
        assert_eq!(zeroes.jetstream_sync_interval, Duration::from_secs(7));
        assert_eq!(zeroes.jetstream_max_memory, Some(0));
        assert_eq!(zeroes.jetstream_max_storage, Some(0));
        assert_eq!(zeroes.jetstream_default_max_consumers, -1);

        let mut bad_duration = ServerConfig::default();
        assert_eq!(
            bad_duration
                .apply_config_text("jetstream { sync: \"5x\" }\n")
                .unwrap_err(),
            "error parsing sync: invalid duration \"5x\""
        );

        let mut bad_size = ServerConfig::default();
        assert_eq!(
            bad_size
                .apply_config_text("jetstream { max_memory_store: \"1GB\" }\n")
                .unwrap_err(),
            "max_memory_store sizes defined as strings must end in K, M, G, T"
        );

        let mut bad_limits = ServerConfig::default();
        assert_eq!(
            bad_limits
                .apply_config_text("jetstream { limits: \"bad\" }\n")
                .unwrap_err(),
            "Expected a map to define JetStreamLimits, got string"
        );

        let mut bad_consumer_limit = ServerConfig::default();
        assert_eq!(
            bad_consumer_limit
                .apply_config_text("jetstream { limits { default_max_consumers: \"x\" } }\n")
                .unwrap_err(),
            "default_max_consumers must be an integer"
        );

        let mut unsupported_limit = ServerConfig::default();
        let error = unsupported_limit
            .apply_config_text("jetstream { limits { unknown_limit: 1 } }\n")
            .unwrap_err();
        assert!(
            error.starts_with("unsupported jetstream limits configuration key \"unknown_limit\""),
            "unexpected error: {error}"
        );

        let mut bad_strict = ServerConfig::default();
        assert_eq!(
            bad_strict
                .apply_config_text("jetstream { strict: \"no\" }\n")
                .unwrap_err(),
            "Expected 'true' or 'false' for bool value, got 'no'"
        );
    }

    #[test]
    fn jetstream_limits_batch_and_duration_fields_parse() {
        let mut limits = ServerConfig::default();
        limits
            .apply_config_text(
                r#"jetstream {
                    limits {
                        max_request_batch: 32
                        max_ack_pending: 64
                        max_ha_assets: 5
                        duplicate_window: "30s"
                        default_max_consumers: 17
                        batch {
                            max_inflight_per_stream: 7
                            max_inflight_total: 9
                            max_msgs: 128
                            timeout: "250ms"
                        }
                    }
                }
"#,
            )
            .unwrap();
        assert_eq!(limits.jetstream_max_request_batch, 32);
        assert_eq!(limits.jetstream_max_ack_pending, 64);
        assert_eq!(limits.jetstream_max_ha_assets, 5);
        assert_eq!(
            limits.jetstream_max_duplicate_window,
            Duration::from_secs(30)
        );
        assert_eq!(limits.jetstream_default_max_consumers, 17);
        assert_eq!(limits.jetstream_max_batch_inflight_per_stream, 7);
        assert_eq!(limits.jetstream_max_batch_inflight_total, 9);
        assert_eq!(limits.jetstream_max_batch_size, 128);
        assert_eq!(
            limits.jetstream_max_batch_timeout,
            Duration::from_millis(250)
        );

        limits
            .apply_config_text(
                r#"jetstream {
                    limits {
                        max_ack_pending: 0
                        duplicate_window: "0"
                        default_max_consumers: 0
                        batch {
                            max_msgs: 0
                            timeout: "0"
                        }
                    }
                }
"#,
            )
            .unwrap();
        assert_eq!(limits.jetstream_max_request_batch, 0);
        assert_eq!(limits.jetstream_max_ack_pending, 0);
        assert_eq!(limits.jetstream_max_duplicate_window, Duration::ZERO);
        assert_eq!(limits.jetstream_default_max_consumers, 1000);
        assert_eq!(limits.jetstream_max_batch_size, 0);
        assert_eq!(limits.jetstream_max_batch_timeout, Duration::ZERO);

        let mut bad_duration = ServerConfig::default();
        assert_eq!(
            bad_duration
                .apply_config_text("jetstream { limits { duplicate_window: \"5x\" } }\n")
                .unwrap_err(),
            "error parsing duplicate_window: invalid duration \"5x\""
        );

        let mut bad_duration_type = ServerConfig::default();
        assert_eq!(
            bad_duration_type
                .apply_config_text("jetstream { limits { duplicate_window: 30 } }\n")
                .unwrap_err(),
            "error parsing duplicate_window: expected duration string"
        );

        let mut bad_batch = ServerConfig::default();
        assert_eq!(
            bad_batch
                .apply_config_text("jetstream { limits { batch: \"bad\" } }\n")
                .unwrap_err(),
            "Expected a map to define batch limits, got string"
        );

        let mut unsupported_batch = ServerConfig::default();
        let error = unsupported_batch
            .apply_config_text("jetstream { limits { batch { unknown: 1 } } }\n")
            .unwrap_err();
        assert!(
            error.starts_with("unsupported jetstream batch limits configuration key \"unknown\""),
            "unexpected error: {error}"
        );

        let mut non_integer = ServerConfig::default();
        assert_eq!(
            non_integer
                .apply_config_text("jetstream { limits { max_ack_pending: \"x\" } }\n")
                .unwrap_err(),
            "max_ack_pending must be an integer"
        );
    }

    #[test]
    fn token_takes_precedence_and_password_only_not_auth() {
        let mut config = ServerConfig {
            username: Some("alice".into()),
            password: Some("secret".into()),
            ..ServerConfig::default()
        };
        assert!(config.auth_required());
        assert!(config.credentials_match(Some("alice"), Some("secret"), None));
        assert!(!config.credentials_match(Some("alice"), Some("wrong"), None));
        assert!(!config.credentials_match(Some("bob"), Some("secret"), None));

        config.auth_token = Some("tok".into());
        assert!(config.credentials_match(None, None, Some("tok")));
        assert!(!config.credentials_match(Some("alice"), Some("secret"), None));

        let password_only = ServerConfig {
            password: Some("secret".into()),
            ..ServerConfig::default()
        };
        assert!(!password_only.auth_required());
        assert!(password_only.credentials_match(None, None, None));
    }

    #[test]
    fn multi_user_auth_and_permissions_match_upstream_rules() {
        let mut config = ServerConfig::default();
        config
            .apply_config_text(
                r#"
                authorization {
                    users: [
                        { user: "alice", password: "secret", permissions: {
                            publish: { allow: ["pub.*", "req.>"], deny: ["pub.secret"] }
                            subscribe: { allow: ["sub.*", "inbox.>"], deny: ["sub.secret"] }
                        } }
                        { user: "bob", password: "hunter2", permissions: { publish: ">", subscribe: ">" } }
                    ]
                }
                "#,
            )
            .unwrap();
        let alice = config
            .authenticate(Some("alice"), Some("secret"), None)
            .unwrap();
        assert!(alice.allows_publish("pub.ok"));
        assert!(alice.allows_publish("pub.deep"));
        assert!(!alice.allows_publish("pub.secret"));
        assert!(!alice.allows_publish("other"));
        assert!(alice.allows_publish("req.anything"));
        assert!(alice.allows_subscribe("sub.ok"));
        assert!(alice.allows_subscribe("sub.*"));
        assert!(!alice.allows_subscribe("sub.>"));
        assert!(!alice.allows_subscribe("sub.secret"));
        assert!(!alice.allows_subscribe("other"));
        assert!(alice.denies_delivery("sub.secret"));
        assert!(!alice.denies_delivery("sub.ok"));
        assert!(
            config
                .authenticate(Some("alice"), Some("wrong"), None)
                .is_none()
        );
        assert!(
            config
                .authenticate(Some("nobody"), Some("secret"), None)
                .is_none()
        );
        assert!(config.authenticate(None, None, Some("secret")).is_none());

        let bob = config
            .authenticate(Some("bob"), Some("hunter2"), None)
            .unwrap();
        assert!(bob.allows_publish("anything.at.all"));
        assert!(bob.allows_subscribe(">"));
    }

    #[test]
    fn default_permissions_apply_only_to_users_without_their_own() {
        let mut config = ServerConfig::default();
        config
            .apply_config_text(
                r#"
                authorization {
                    default_permissions: { publish: ["default.>"], subscribe: ["default.>"] }
                    users: [
                        { user: "a", password: "1" }
                        { user: "b", password: "2", permissions: { publish: "custom.>" } }
                    ]
                }
                "#,
            )
            .unwrap();
        let a = config.authenticate(Some("a"), Some("1"), None).unwrap();
        assert!(a.allows_publish("default.x"));
        assert!(!a.allows_publish("custom.x"));
        let b = config.authenticate(Some("b"), Some("2"), None).unwrap();
        assert!(b.allows_publish("custom.x"));
        assert!(!b.allows_publish("default.x"));
        assert!(b.allows_subscribe("anything"));
    }

    #[test]
    fn tls_block_parses_supported_subset_and_rejects_unsupported_fields() {
        let mut config = ServerConfig::default();
        config
            .apply_config_text(
                r#"
                tls {
                    cert_file: "/tmp/server.pem"
                    key_file: "/tmp/server.key"
                    ca_file: "/tmp/ca.pem"
                    verify: true
                    timeout: "250ms"
                    handshake_first: true
                }
                "#,
            )
            .unwrap();
        let tls = config.tls.expect("tls configured");
        assert_eq!(tls.cert_file.to_str(), Some("/tmp/server.pem"));
        assert_eq!(tls.key_file.to_str(), Some("/tmp/server.key"));
        assert_eq!(tls.ca_file.unwrap().to_str(), Some("/tmp/ca.pem"));
        assert!(tls.verify_client);
        assert!(!tls.verify_optional);
        assert!(tls.handshake_first);
        assert_eq!(tls.timeout, Duration::from_millis(250));

        let mut optional = ServerConfig::default();
        optional
            .apply_config_text(
                "tls { cert_file: \"a\" key_file: \"b\" ca_file: \"ca\" verify: \"optional\" }",
            )
            .unwrap();
        let optional = optional.tls.expect("optional TLS configured");
        assert!(optional.verify_optional);
        assert!(!optional.verify_client);

        let mut invalid = ServerConfig::default();
        assert!(
            invalid
                .apply_config_text(
                    "tls { cert_file: \"a\" key_file: \"b\" ca_file: \"ca\" verify: \"optional\" verify_and_map: true }"
                )
                .is_err()
        );
        let mut pinned = ServerConfig::default();
        let pin = "A".repeat(64);
        pinned
            .apply_config_text(&format!(
                "tls {{ cert_file: \"a\" key_file: \"b\" pinned_certs: [\"{pin}\"] }}"
            ))
            .unwrap();
        assert_eq!(pinned.tls.unwrap().pinned_certs, vec!["a".repeat(64)]);
        assert!(
            invalid
                .apply_config_text(
                    "tls { cert_file: \"a\" key_file: \"b\" pinned_certs: [\"xyz\"] }"
                )
                .is_err()
        );
        assert!(
            invalid
                .apply_config_text("tls { cert_file: \"a\" }")
                .is_err()
        );
    }

    #[test]
    fn tls_handshake_first_parses_auto_fallback_and_durations() {
        let cases = [
            ("true", true, Duration::ZERO),
            ("false", false, Duration::ZERO),
            ("\"on\"", true, Duration::ZERO),
            ("\"off\"", false, Duration::ZERO),
            ("auto", true, Duration::from_millis(50)),
            ("\"auto_fallback\"", true, Duration::from_millis(50)),
            ("\"300ms\"", true, Duration::from_millis(300)),
            ("\"1.5s\"", true, Duration::from_millis(1500)),
            ("\"+250ms\"", true, Duration::from_millis(250)),
            ("\"-250ms\"", true, Duration::ZERO),
        ];
        for (value, first, fallback) in cases {
            let mut config = ServerConfig::default();
            config
                .apply_config_text(&format!(
                    "tls {{ cert_file: \"a\" key_file: \"b\" handshake_first: {value} }}"
                ))
                .unwrap();
            let tls = config.tls.expect("tls configured");
            assert_eq!(tls.handshake_first, first, "value {value}");
            assert_eq!(tls.handshake_first_fallback, fallback, "value {value}");
        }
        let mut invalid = ServerConfig::default();
        assert!(
            invalid
                .apply_config_text(
                    "tls { cert_file: \"a\" key_file: \"b\" handshake_first: \"bogus\" }"
                )
                .is_err()
        );
    }

    #[test]
    fn allow_responses_parses_defaults_limits_and_publish_restriction() {
        let mut config = ServerConfig::default();
        config
            .apply_config_text(
                r#"
                authorization {
                    users: [
                        { user: "svc", password: "p", permissions: { subscribe: ["svc"], allow_responses: true } }
                        { user: "limited", password: "p", permissions: { subscribe: ["svc"], allow_responses: { max_responses: 2, expiration: "300ms" } } }
                        { user: "unlimited", password: "p", permissions: { publish: { allow: ["ok"] }, subscribe: ["svc"], allow_responses: { max: -1, ttl: "1.5s" } } }
                        { user: "defaults", password: "p", permissions: { allow_responses: { max: 0, ttl: "0s" } } }
                    ]
                }
                "#,
            )
            .unwrap();
        let svc = &config.users[0].permissions;
        let svc_response = svc.allow_responses.as_ref().expect("allow_responses");
        assert_eq!(svc_response.max_msgs, 1);
        assert_eq!(svc_response.expires, Duration::from_secs(120));
        assert!(svc.publish.allow_specified);
        assert!(svc.publish.allow.is_empty());
        assert!(!svc.allows_publish("svc"));

        let limited = &config.users[1].permissions;
        let limited_response = limited.allow_responses.as_ref().expect("allow_responses");
        assert_eq!(limited_response.max_msgs, 2);
        assert_eq!(limited_response.expires, Duration::from_millis(300));

        let unlimited = &config.users[2].permissions;
        let unlimited_response = unlimited.allow_responses.as_ref().expect("allow_responses");
        assert_eq!(unlimited_response.max_msgs, -1);
        assert_eq!(unlimited_response.expires, Duration::from_millis(1500));
        assert_eq!(unlimited.publish.allow, vec!["ok"]);
        assert!(unlimited.allows_publish("ok"));
        assert!(!unlimited.allows_publish("other"));

        let defaults = &config.users[3].permissions;
        let defaults_response = defaults.allow_responses.as_ref().expect("allow_responses");
        assert_eq!(defaults_response.max_msgs, 1);
        assert_eq!(defaults_response.expires, Duration::from_secs(120));
    }

    #[test]
    fn queue_qualified_subscribe_permissions_follow_upstream_matching() {
        let mut config = ServerConfig::default();
        config
            .apply_config_text(
                r#"
                authorization {
                    users: [
                        { user: "workers", password: "p", permissions: { subscribe: { allow: ["svc workers.*"] } } }
                        { user: "denyq", password: "p", permissions: { subscribe: { allow: [">"], deny: ["svc bad.*"] } } }
                        { user: "delivery", password: "p", permissions: { subscribe: { allow: ["svc.>"], deny: ["svc.secret workers.*"] } } }
                        { user: "both", password: "p", permissions: { subscribe: { allow: ["svc", "svc other"] } } }
                    ]
                }
                "#,
            )
            .unwrap();
        let workers = &config.users[0].permissions;
        assert_eq!(workers.subscribe.allow, vec!["svc workers.*"]);
        assert!(workers.allows_subscribe_with_queue("svc", Some("workers.eu")));
        assert!(!workers.allows_subscribe_with_queue("svc", Some("workers")));
        assert!(!workers.allows_subscribe_with_queue("svc", Some("other")));
        assert!(!workers.allows_subscribe("svc"));

        let denyq = &config.users[1].permissions;
        assert!(denyq.allows_subscribe("svc"));
        assert!(denyq.allows_subscribe_with_queue("svc", Some("good")));
        assert!(denyq.allows_subscribe_with_queue("svc", Some("bad")));
        assert!(!denyq.allows_subscribe_with_queue("svc", Some("bad.eu")));

        let delivery = &config.users[2].permissions;
        assert!(delivery.allows_subscribe("svc.>"));
        assert!(delivery.allows_subscribe_with_queue("svc.>", Some("workers.eu")));
        assert!(delivery.denies_delivery_with_queue("svc.secret", Some("workers.eu")));
        assert!(!delivery.denies_delivery_with_queue("svc.secret", Some("other")));
        assert!(!delivery.denies_delivery("svc.secret"));
        assert!(!delivery.denies_delivery_with_queue("svc.public", Some("workers.eu")));

        let both = &config.users[3].permissions;
        assert!(both.allows_subscribe("svc"));
        assert!(both.allows_subscribe_with_queue("svc", Some("other")));
        // Upstream allows the queue-specific entries to override the
        // unqualified psubs result when a queue name is supplied.
        assert!(!both.allows_subscribe_with_queue("svc", Some("good")));

        let mut invalid = ServerConfig::default();
        assert!(
            invalid
                .apply_config_text(
                    "authorization { users: [ { user: \"q\", permissions: { publish: { allow: [\"svc workers\"] } } } ] }"
                )
                .is_err()
        );
        assert!(
            invalid
                .apply_config_text(
                    "authorization { users: [ { user: \"q\", permissions: { subscribe: { allow: [\"svc bad..queue\"] } } } ] }"
                )
                .is_err()
        );
        assert!(
            invalid
                .apply_config_text(
                    "authorization { users: [ { user: \"q\", permissions: { subscribe: { allow: [\"svc two queues\"] } } } ] }"
                )
                .is_err()
        );
    }

    #[test]
    fn tls_min_version_parses_supported_versions_and_rejects_older() {
        for (text, expected) in [("1.2", TlsMinVersion::Tls12), ("1.3", TlsMinVersion::Tls13)] {
            let mut config = ServerConfig::default();
            config
                .apply_config_text(&format!(
                    "tls {{ cert_file: \"a\" key_file: \"b\" min_version: \"{text}\" }}"
                ))
                .unwrap();
            assert_eq!(
                config.tls.expect("tls configured").min_version,
                Some(expected)
            );
        }
        let mut invalid = ServerConfig::default();
        for text in ["1.0", "1.1", "1.4", "TLS1.2", ""] {
            assert!(
                invalid
                    .apply_config_text(&format!(
                        "tls {{ cert_file: \"a\" key_file: \"b\" min_version: \"{text}\" }}"
                    ))
                    .is_err(),
                "min_version {text:?}"
            );
        }
        assert!(
            invalid
                .apply_config_text("tls { cert_file: \"a\" key_file: \"b\" min_version: 1.3 }")
                .is_err()
        );
    }

    #[test]
    fn tls_cipher_suites_parse_supported_aead_suites_and_reject_unsupported() {
        let parse = |text: &str| -> Result<Option<TlsConfig>, String> {
            let mut config = ServerConfig::default();
            config.apply_config_text(text)?;
            Ok(config.tls)
        };

        let default_tls = parse("tls { cert_file: \"a\" key_file: \"b\" }")
            .unwrap()
            .expect("tls configured");
        assert_eq!(default_tls.cipher_suites, None);
        assert!(!default_tls.allow_insecure_cipher_suites);

        let tls = parse(
            r#"tls {
                cert_file: "a"
                key_file: "b"
                cipher_suites: [
                    "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
                    "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
                    "TLS_AES_128_GCM_SHA256",
                    "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"
                ]
                allow_insecure_cipher_suites: true
            }"#,
        )
        .unwrap()
        .expect("tls configured");
        assert_eq!(
            tls.cipher_suites,
            Some(vec![
                TlsCipherSuite::EcdheEcdsaAes128GcmSha256,
                TlsCipherSuite::EcdheEcdsaAes256GcmSha384,
                TlsCipherSuite::Tls13Aes128GcmSha256,
            ])
        );
        assert!(tls.allow_insecure_cipher_suites);

        let empty = parse("tls { cert_file: \"a\" key_file: \"b\" cipher_suites: [] }")
            .expect_err("empty cipher_suites must fail");
        assert_eq!(
            empty,
            "error parsing tls config, 'cipher_suites' cannot be empty"
        );
        let unknown =
            parse("tls { cert_file: \"a\" key_file: \"b\" cipher_suites: [\"TLS_FAKE\"] }")
                .expect_err("unknown cipher must fail");
        assert_eq!(unknown, "unrecognized cipher TLS_FAKE");

        let cbc = parse(
            "tls { cert_file: \"a\" key_file: \"b\" cipher_suites: [\"TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA\"] }",
        )
        .expect_err("CBC cipher must be rejected by the rustls subset");
        assert!(cbc.contains("not supported by the rustls backend in this subset"));

        let insecure = parse(
            "tls { cert_file: \"a\" key_file: \"b\" cipher_suites: [\"TLS_RSA_WITH_AES_128_GCM_SHA256\"] }",
        )
        .expect_err("insecure cipher without allow flag must fail");
        assert_eq!(
            insecure,
            "insecure cipher suites configured without 'allow_insecure_cipher_suites' option set: TLS_RSA_WITH_AES_128_GCM_SHA256"
        );
        let insecure_allowed = parse(
            "tls { cert_file: \"a\" key_file: \"b\" cipher_suites: [\"TLS_RSA_WITH_AES_128_GCM_SHA256\"] allow_insecure_cipher_suites: true }",
        )
        .expect_err("insecure cipher is still unsupported at runtime");
        assert!(insecure_allowed.contains("not supported by the rustls backend in this subset"));

        let flag_type =
            parse("tls { cert_file: \"a\" key_file: \"b\" allow_insecure_cipher_suites: \"yes\" }")
                .expect_err("allow_insecure_cipher_suites must be boolean");
        assert_eq!(
            flag_type,
            "error parsing tls config, expected 'allow_insecure_cipher_suites' to be a boolean"
        );
        assert!(
            parse(
                "tls { cert_file: \"a\" key_file: \"b\" cipher_suites: \"TLS_AES_128_GCM_SHA256\" }"
            )
            .is_err()
        );
    }

    #[test]
    fn bcrypt_passwords_and_tokens_match_upstream_auth_semantics() {
        let user_hash = bcrypt::hash("userpw", 4).unwrap();
        let simple_hash = bcrypt::hash("simplepw", 4).unwrap();
        let token_hash = bcrypt::hash("tokenpw", 4).unwrap();

        let mut users = ServerConfig::default();
        users
            .apply_config_text(&format!(
                "authorization {{ users: [ {{ user: \"bcryptuser\", password: \"{user_hash}\" }} ] }}"
            ))
            .unwrap();
        assert!(
            users
                .authenticate(Some("bcryptuser"), Some("userpw"), None)
                .is_some()
        );
        assert!(
            users
                .authenticate(Some("bcryptuser"), Some("wrong"), None)
                .is_none()
        );
        assert_eq!(
            users.authorized_user_name(Some("bcryptuser"), Some("userpw"), None),
            Some("bcryptuser".to_owned())
        );

        let mut malformed = ServerConfig::default();
        malformed
            .apply_config_text(
                "authorization { users: [ { user: \"u\", password: \"$2b$04$short\" } ] }",
            )
            .unwrap();
        assert!(
            malformed
                .authenticate(Some("u"), Some("anything"), None)
                .is_none()
        );

        let mut simple = ServerConfig::default();
        simple
            .apply_config_text(&format!(
                "authorization {{ user: \"simpleuser\", password: \"{simple_hash}\" }}"
            ))
            .unwrap();
        assert!(
            simple
                .authenticate(Some("simpleuser"), Some("simplepw"), None)
                .is_some()
        );
        assert!(
            simple
                .authenticate(Some("simpleuser"), Some("wrong"), None)
                .is_none()
        );
        assert_eq!(
            simple.authorized_user_name(Some("simpleuser"), Some("simplepw"), None),
            Some("simpleuser".to_owned())
        );

        let mut token = ServerConfig::default();
        token
            .apply_config_text(&format!("authorization {{ token: \"{token_hash}\" }}"))
            .unwrap();
        assert!(token.authenticate(None, None, Some("tokenpw")).is_some());
        assert!(token.authenticate(None, None, Some("wrong")).is_none());
        assert_eq!(
            token.authorized_user_name(None, None, Some("tokenpw")),
            Some("[REDACTED]".to_owned())
        );

        let mut plain = ServerConfig::default();
        plain
            .apply_config_text(
                "authorization { users: [ { user: \"plain\", password: \"plainpw\" } ] }",
            )
            .unwrap();
        assert!(
            plain
                .authenticate(Some("plain"), Some("plainpw"), None)
                .is_some()
        );
        assert!(
            plain
                .authenticate(Some("plain"), Some("wrong"), None)
                .is_none()
        );

        for prefix in ["$2a$", "$2y$"] {
            let variant = format!("{prefix}{}", &user_hash[4..]);
            let mut variant_config = ServerConfig::default();
            variant_config
                .apply_config_text(&format!(
                    "authorization {{ users: [ {{ user: \"u\", password: \"{variant}\" }} ] }}"
                ))
                .unwrap();
            assert!(
                variant_config
                    .authenticate(Some("u"), Some("userpw"), None)
                    .is_some(),
                "bcrypt prefix {prefix}"
            );
        }
    }

    #[test]
    fn websocket_block_parses_supported_subset_and_rejects_unsupported_fields() {
        let mut config = ServerConfig::default();
        config
            .apply_config_text(
                r#"
                websocket {
                    host: "127.0.0.1"
                    port: -1
                    no_tls: true
                    advertise: "ws.example.test"
                    compression: false
                    handshake_timeout: "750ms"
                    tls {
                        cert_file: "/tmp/ws-cert.pem"
                        key_file: "/tmp/ws-key.pem"
                        ca_file: "/tmp/ws-ca.pem"
                        verify: true
                        verify_and_map: true
                        timeout: "3s"
                    }
                }
                "#,
            )
            .unwrap();
        let websocket = config.websocket.expect("websocket configured");
        assert_eq!(websocket.host.to_string(), "127.0.0.1");
        assert_eq!(websocket.port, -1);
        assert!(websocket.no_tls);
        assert_eq!(websocket.advertise.as_deref(), Some("ws.example.test"));
        assert!(!websocket.compression);
        assert_eq!(websocket.handshake_timeout, Duration::from_millis(750));
        let tls = websocket.tls.expect("websocket-specific TLS parsed");
        assert_eq!(tls.cert_file, PathBuf::from("/tmp/ws-cert.pem"));
        assert_eq!(tls.key_file, PathBuf::from("/tmp/ws-key.pem"));
        assert_eq!(tls.ca_file, Some(PathBuf::from("/tmp/ws-ca.pem")));
        assert!(tls.verify_client);
        assert!(tls.map);
        assert_eq!(tls.timeout, Duration::from_secs(3));

        let mut optional = ServerConfig::default();
        optional
            .apply_config_text(
                "websocket { port: 8080 tls { cert_file: \"/tmp/cert.pem\" key_file: \"/tmp/key.pem\" ca_file: \"/tmp/ca.pem\" verify: \"optional\" } }",
            )
            .unwrap();
        let optional_tls = optional
            .websocket
            .unwrap()
            .tls
            .expect("optional TLS parsed");
        assert!(optional_tls.verify_optional);
        assert!(!optional_tls.verify_client);

        let mut invalid = ServerConfig::default();
        assert!(
            invalid
                .apply_config_text(
                    "websocket { port: 8080 tls { cert_file: \"/tmp/cert.pem\" key_file: \"/tmp/key.pem\" ca_file: \"/tmp/ca.pem\" verify: \"optional\" verify_and_map: true } }"
                )
                .is_err()
        );

        assert!(
            invalid
                .apply_config_text("websocket { port: 8080 advertise: 123 }")
                .is_err()
        );
        assert!(
            invalid
                .apply_config_text("websocket { port: 70000 }")
                .is_err()
        );
        assert!(
            invalid
                .apply_config_text("websocket { port: 8080 no_tls: \"yes\" }")
                .is_err()
        );
    }

    #[test]
    fn websocket_ping_interval_parses_duration_and_integer_seconds() {
        let mut duration_config = ServerConfig::default();
        duration_config
            .apply_config_text("websocket { port: 8080 ping_interval: \"250ms\" }")
            .unwrap();
        assert_eq!(
            duration_config.websocket.unwrap().ping_interval,
            Duration::from_millis(250)
        );

        let mut seconds_config = ServerConfig::default();
        seconds_config
            .apply_config_text("websocket { port: 8080 ping_interval: 7 }")
            .unwrap();
        assert_eq!(
            seconds_config.websocket.unwrap().ping_interval,
            Duration::from_secs(7)
        );

        let mut zero_config = ServerConfig::default();
        zero_config
            .apply_config_text("websocket { port: 8080 ping_interval: \"0\" }")
            .unwrap();
        assert_eq!(zero_config.websocket.unwrap().ping_interval, Duration::ZERO);

        let mut invalid = ServerConfig::default();
        assert!(
            invalid
                .apply_config_text("websocket { port: 8080 ping_interval: \"soon\" }")
                .is_err()
        );
        assert!(
            invalid
                .apply_config_text("websocket { port: 8080 ping_interval: -1 }")
                .is_err()
        );
    }

    #[test]
    fn allowed_connection_types_parse_and_gate_users_and_nkeys() {
        let key_pair = nkeys::KeyPair::new_user();
        let public_key = key_pair.public_key();
        let mut config = ServerConfig::default();
        config
            .apply_config_text(&format!(
                r#"
                authorization {{
                    users: [
                        {{ user: "ws", pass: "pw", allowed_connection_types: ["websocket"] }}
                        {{ user: "tcp", pass: "pw", connection_types: "standard" }}
                        {{ user: "mqtt", pass: "pw", clients: ["MQTT", "MQTT_WS"] }}
                        {{ nkey: "{public_key}", allowed_connection_types: ["WEBSOCKET"] }}
                    ]
                }}
                "#
            ))
            .unwrap();
        assert_eq!(config.users[0].allowed_connection_types, vec!["WEBSOCKET"]);
        assert_eq!(config.users[1].allowed_connection_types, vec!["STANDARD"]);
        assert_eq!(
            config.users[2].allowed_connection_types,
            vec!["MQTT", "MQTT_WS"]
        );
        assert_eq!(
            config.nkey_users[0].allowed_connection_types,
            vec!["WEBSOCKET"]
        );

        let accepts = |config: &ServerConfig, user, password, websocket| {
            config
                .authenticate_connect_for_transport(
                    Some(user),
                    Some(password),
                    None,
                    None,
                    None,
                    None,
                    None,
                    websocket,
                )
                .is_some()
        };
        assert!(accepts(&config, "ws", "pw", true));
        assert!(!accepts(&config, "ws", "pw", false));
        assert!(accepts(&config, "tcp", "pw", false));
        assert!(!accepts(&config, "tcp", "pw", true));
        assert!(!accepts(&config, "mqtt", "pw", false));
        assert!(!accepts(&config, "mqtt", "pw", true));

        config.no_auth_user = Some(public_key.clone());
        assert!(
            config
                .authenticate_connect_for_transport(
                    None,
                    None,
                    None,
                    Some(&public_key),
                    None,
                    None,
                    Some("nonce"),
                    true,
                )
                .is_some()
        );
        assert!(
            config
                .authenticate_connect_for_transport(
                    None,
                    None,
                    None,
                    Some(&public_key),
                    None,
                    None,
                    Some("nonce"),
                    false,
                )
                .is_none()
        );

        let mut invalid = ServerConfig::default();
        assert!(
            invalid
                .apply_config_text(
                    "authorization { users: [ { user: \"x\", pass: \"p\", allowed_connection_types: [\"BOGUS\"] } ] }"
                )
                .is_err()
        );
    }

    #[test]
    fn authorization_nkey_user_parses_validates_and_applies_defaults() {
        use base64::Engine as _;
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;

        let key_pair = nkeys::KeyPair::new_user();
        let public_key = key_pair.public_key();
        let mut config = ServerConfig::default();
        config
            .apply_config_text(&format!(
                r#"
                authorization {{
                    default_permissions: {{
                        publish: ["orders.>"]
                        subscribe: ["orders.>"]
                    }}
                    users: [
                        {{ nkey: "{public_key}" }}
                        {{ user: "alice", password: "secret" }}
                    ]
                }}
                "#
            ))
            .unwrap();
        assert!(config.auth_required());
        assert!(config.requires_nonce());
        assert_eq!(config.nkey_users.len(), 1);
        assert_eq!(config.nkey_users[0].nkey, public_key);
        assert!(
            config.nkey_users[0]
                .permissions
                .allows_publish("orders.new")
        );
        assert!(
            !config.nkey_users[0]
                .permissions
                .allows_publish("secret.new")
        );

        let nonce = "nonce-value";
        let signature = URL_SAFE_NO_PAD.encode(key_pair.sign(nonce.as_bytes()).unwrap());
        let (authorized, permissions) = config
            .authenticate_connect(
                None,
                None,
                None,
                Some(&public_key),
                Some(&signature),
                None,
                Some(nonce),
            )
            .expect("valid nkey signature authenticates");
        assert_eq!(authorized.as_deref(), Some(public_key.as_str()));
        assert!(permissions.allows_publish("orders.new"));
        assert!(!permissions.allows_subscribe("secret.>"));
        assert!(
            config
                .authenticate_connect(
                    None,
                    None,
                    None,
                    Some(&public_key),
                    Some(&signature),
                    None,
                    Some("other-nonce"),
                )
                .is_none()
        );
        assert!(
            config
                .authenticate_connect(None, None, None, Some(&public_key), None, None, Some(nonce),)
                .is_none()
        );
        assert!(
            config
                .authenticate_connect(None, None, None, None, None, Some("jwt"), None)
                .is_none()
        );
        assert!(
            config
                .authenticate_connect(
                    Some("alice"),
                    Some("wrong"),
                    None,
                    None,
                    None,
                    None,
                    Some(nonce)
                )
                .is_none()
        );

        let mut no_auth = ServerConfig::default();
        no_auth
            .apply_config_text(&format!(
                r#"no_auth_user: "{public_key}"
                authorization {{ users: [ {{ nkey: "{public_key}" }} ] }}"#
            ))
            .unwrap();
        let (authorized, _) = no_auth
            .authenticate_connect(None, None, None, None, None, None, Some(nonce))
            .expect("no_auth_user nkey needs no signature");
        assert_eq!(authorized.as_deref(), Some(public_key.as_str()));

        let mut invalid = ServerConfig::default();
        assert!(
            invalid
                .apply_config_text("authorization { users: [ { nkey: \"U-not-a-valid-key\" } ] }")
                .is_err()
        );
        assert!(
            invalid
                .apply_config_text(&format!(
                    "authorization {{ users: [ {{ nkey: \"{public_key}\", user: \"x\" }} ] }}"
                ))
                .is_err()
        );
        assert!(
            invalid
                .apply_config_text(&format!(
                    "authorization {{ users: [ {{ nkey: \"{public_key}\" }} {{ nkey: \"{public_key}\" }} ] }}"
                ))
                .is_err()
        );
    }

    #[test]
    fn websocket_origin_and_header_options_parse() {
        let mut config = ServerConfig::default();
        config
            .apply_config_text(
                r#"
                websocket {
                    port: 8080
                    same_origin: true
                    allowed_origins: ["http://allowed.example", "https://secure.example:8443"]
                    headers: {
                        "X-Custom": "first"
                        "x-custom": "last"
                        "Server": "nats-rs-ws"
                    }
                }
                "#,
            )
            .unwrap();
        let websocket = config.websocket.expect("websocket configured");
        assert!(websocket.same_origin);
        assert_eq!(
            websocket.allowed_origins,
            vec!["http://allowed.example", "https://secure.example:8443"]
        );
        assert_eq!(
            websocket.headers,
            vec![
                ("X-Custom".to_owned(), "last".to_owned()),
                ("Server".to_owned(), "nats-rs-ws".to_owned())
            ]
        );

        let mut string_form = ServerConfig::default();
        string_form
            .apply_config_text("websocket { port: 8080 allowed_origin: \"http://one.example\" }")
            .unwrap();
        assert_eq!(
            string_form.websocket.unwrap().allowed_origins,
            vec!["http://one.example"]
        );
    }

    #[test]
    fn websocket_authorization_and_cookie_options_parse() {
        let mut config = ServerConfig::default();
        config
            .apply_config_text(
                r#"
                websocket {
                    port: 8080
                    no_tls: true
                    authorization {
                        user: "wsuser"
                        pass: "wspw"
                        timeout: 0.5
                    }
                    no_auth_user: "alice"
                    user_cookie: "nats_user"
                    pass_cookie: "nats_pass"
                    token_cookie: "nats_token"
                    jwt_cookie: "nats_jwt"
                }
                "#,
            )
            .unwrap();
        let websocket = config.websocket.expect("websocket configured");
        assert_eq!(websocket.username.as_deref(), Some("wsuser"));
        assert_eq!(websocket.password.as_deref(), Some("wspw"));
        assert_eq!(websocket.auth_timeout, Some(Duration::from_millis(500)));
        assert_eq!(websocket.no_auth_user.as_deref(), Some("alice"));
        assert_eq!(websocket.user_cookie.as_deref(), Some("nats_user"));
        assert_eq!(websocket.pass_cookie.as_deref(), Some("nats_pass"));
        assert_eq!(websocket.token_cookie.as_deref(), Some("nats_token"));
        assert_eq!(websocket.jwt_cookie.as_deref(), Some("nats_jwt"));
        assert!(websocket.auth_override());

        let mut password_only = ServerConfig::default();
        password_only
            .apply_config_text("websocket { port: 8080 authorization { password: \"ignored\" } }")
            .unwrap();
        assert!(!password_only.websocket.unwrap().auth_override());
    }

    #[test]
    fn no_fast_producer_stall_defaults_false_and_parses_boolean() {
        let mut config = ServerConfig::default();
        assert!(!config.no_fast_producer_stall);
        config
            .apply_config_text("no_fast_producer_stall: true\n")
            .unwrap();
        assert!(config.no_fast_producer_stall);
        config
            .apply_config_text("no_fast_producer_stall: false\n")
            .unwrap();
        assert!(!config.no_fast_producer_stall);
        assert_eq!(
            config
                .apply_config_text("no_fast_producer_stall: 1\n")
                .unwrap_err(),
            "no_fast_producer_stall must be a boolean"
        );
    }

    #[test]
    fn config_digest_matches_go_canonical_json() {
        let parsed = conf::parse(
            "host: \"127.0.0.1\"\nport: 14301\nhttp_port: 18301\nmax_payload: 1048576\n",
        )
        .unwrap();
        assert_eq!(
            config_digest_for_value(&parsed),
            "sha256:33fcc532262294d21dfddc7996328f1bd3bfb440f9bf0137bfaa6e466d58240c"
        );

        let parsed = conf::parse("server_name: \"a<&>b\"\nwrite_deadline: 1.5\n").unwrap();
        let mut canonical = String::new();
        append_go_canonical_json(&parsed, &mut canonical);
        assert_eq!(
            canonical,
            r#"{"server_name":"a\u003c\u0026\u003eb","write_deadline":1.5}"#
        );
    }
}
