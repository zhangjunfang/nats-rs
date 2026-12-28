use std::io;
use std::net::IpAddr;
use std::path::PathBuf;

use clap::Parser;
use nats_rs::{NATS_RS_VERSION, Server, ServerConfig, TARGET_NATS_VERSION, TlsConfig};

#[derive(Debug, Parser)]
#[command(
    name = "nats-rs",
    version,
    about = "A Rust implementation targeting nats-server 2.15.4 semantics"
)]
struct Cli {
    /// Host address to bind.
    #[arg(short = 'a', long = "addr")]
    addr: Option<IpAddr>,

    /// Client port. -1 selects an available random port; 0 means the default 4222.
    #[arg(short = 'p', long = "port", allow_hyphen_values = true)]
    port: Option<i32>,

    /// Server name reported in INFO. Defaults to the generated server ID.
    #[arg(short = 'n', long = "name")]
    name: Option<String>,

    /// Maximum payload bytes accepted from a client.
    #[arg(long = "max_payload")]
    max_payload: Option<usize>,

    /// Maximum control-line argument bytes.
    #[arg(long = "max_control_line")]
    max_control_line: Option<usize>,

    /// Maximum CONNECT argument bytes.
    #[arg(long = "max_connect_line")]
    max_connect_line: Option<usize>,

    /// Configuration file (v0.2.0 top-level scalar subset).
    #[arg(short = 'c', long = "config")]
    config: Option<PathBuf>,

    /// Username required for connections (simple auth).
    #[arg(long = "user")]
    user: Option<String>,

    /// Password required for connections (simple auth).
    #[arg(long = "pass", allow_hyphen_values = true)]
    pass: Option<String>,

    /// Authorization token required for connections (takes precedence over user/pass).
    #[arg(long = "auth", allow_hyphen_values = true)]
    auth: Option<String>,

    /// Enable TLS for client connections.
    #[arg(long = "tls")]
    tls: bool,

    /// Server certificate PEM file.
    #[arg(long = "tlscert")]
    tlscert: Option<PathBuf>,

    /// Server private key PEM file.
    #[arg(long = "tlskey")]
    tlskey: Option<PathBuf>,

    /// Require and verify a client certificate.
    #[arg(long = "tlsverify")]
    tlsverify: bool,

    /// CA certificate PEM file used to verify client certificates.
    #[arg(long = "tlscacert")]
    tlscacert: Option<PathBuf>,

    /// HTTP monitoring port for /healthz, /varz and /connz (0 disables, -1 random).
    #[arg(short = 'm', long = "http_port", allow_hyphen_values = true)]
    http_port: Option<i64>,

    /// Enable the in-memory JetStream Stream API and message publishing.
    #[arg(long = "jetstream", alias = "js")]
    jetstream: bool,

    /// JetStream store directory. Memory streams remain memory-only. File streams
    /// use this implementation's custom JSON snapshot at
    /// `jetstream/nats-rs-state-v1.json`; this is not nats-server's filestore format.
    #[arg(long = "store_dir")]
    store_dir: Option<PathBuf>,
}

fn config_from_cli(cli: Cli) -> io::Result<ServerConfig> {
    let mut config = ServerConfig::default();
    if let Some(path) = cli.config.as_deref() {
        config.load_config_file(path)?;
    }
    if let Some(addr) = cli.addr {
        config.addr = addr;
    }
    if let Some(port) = cli.port {
        config.port = match port {
            -1 => 0,
            0 => 4222,
            value @ 1..=65535 => value as u16,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "port must be -1 or between 0 and 65535",
                ));
            }
        };
    }
    if let Some(name) = cli.name {
        config.server_name = Some(name);
    }
    if let Some(value) = cli.max_payload {
        config.max_payload = value;
    }
    if let Some(value) = cli.max_control_line {
        config.max_control_line = value;
    }
    if let Some(value) = cli.max_connect_line {
        config.max_connect_line = value;
    }
    if let Some(user) = cli.user {
        config.username = Some(user);
    }
    if let Some(pass) = cli.pass {
        config.password = Some(pass);
    }
    if let Some(auth) = cli.auth {
        config.auth_token = Some(auth);
    }
    if let Some(port) = cli.http_port {
        if port < -1 || port > u16::MAX as i64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "--http_port must be -1..65535",
            ));
        }
        config.http_port = port;
    }
    if cli.jetstream {
        config.jetstream = true;
    }
    if let Some(store_dir) = cli.store_dir {
        config.store_dir = Some(store_dir);
    }
    let cli_tls = cli.tls
        || cli.tlscert.is_some()
        || cli.tlskey.is_some()
        || cli.tlscacert.is_some()
        || cli.tlsverify;
    if cli_tls {
        let previous = config.tls.take();
        let cert_file = cli
            .tlscert
            .or_else(|| previous.as_ref().map(|tls| tls.cert_file.clone()))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "TLS requires --tlscert or tls.cert_file",
                )
            })?;
        let key_file = cli
            .tlskey
            .or_else(|| previous.as_ref().map(|tls| tls.key_file.clone()))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "TLS requires --tlskey or tls.key_file",
                )
            })?;
        let ca_file = cli
            .tlscacert
            .or_else(|| previous.as_ref().and_then(|tls| tls.ca_file.clone()));
        config.tls = Some(TlsConfig {
            cert_file,
            key_file,
            ca_file,
            verify_client: cli.tlsverify || previous.as_ref().is_some_and(|tls| tls.verify_client),
            verify_optional: !cli.tlsverify
                && previous.as_ref().is_some_and(|tls| tls.verify_optional),
            pinned_certs: previous
                .as_ref()
                .map(|tls| tls.pinned_certs.clone())
                .unwrap_or_default(),
            map: previous.as_ref().is_some_and(|tls| tls.map),
            handshake_first: previous.as_ref().is_some_and(|tls| tls.handshake_first),
            handshake_first_fallback: previous
                .as_ref()
                .map(|tls| tls.handshake_first_fallback)
                .unwrap_or_default(),
            min_version: previous.as_ref().and_then(|tls| tls.min_version),
            cipher_suites: previous.as_ref().and_then(|tls| tls.cipher_suites.clone()),
            allow_insecure_cipher_suites: previous
                .as_ref()
                .is_some_and(|tls| tls.allow_insecure_cipher_suites),
            timeout: previous
                .map(|tls| tls.timeout)
                .unwrap_or(std::time::Duration::from_secs(2)),
        });
    }
    Ok(config)
}

async fn termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn feature_flag_log_lines(flags: &std::collections::HashMap<String, bool>) -> Vec<String> {
    if flags.is_empty() {
        return Vec::new();
    }
    const DEFAULTS: [(&str, bool); 4] = [
        ("js_ack_fc_v2", false),
        ("js_api_reply_v2", false),
        ("js_raft_delete_range", true),
        ("js_snapshot_sources", false),
    ];
    let mut keys = flags.keys().collect::<Vec<_>>();
    keys.sort();
    let mut configured = Vec::new();
    let mut unsupported = Vec::new();
    for key in keys {
        let enabled = flags[key];
        let Some((_, default)) = DEFAULTS.iter().find(|(name, _)| *name == key.as_str()) else {
            unsupported.push(key.clone());
            continue;
        };
        let state = match (*default, enabled) {
            (true, true) => "enabled",
            (true, false) => "opt-out",
            (false, true) => "opt-in",
            (false, false) => "disabled",
        };
        configured.push(format!("{key} ({state})"));
    }
    let configured_text = if configured.is_empty() {
        "none".to_owned()
    } else {
        configured.join(", ")
    };
    let mut lines = vec![
        "  Feature flags:".to_owned(),
        format!("    Configured:    {configured_text}"),
    ];
    if !unsupported.is_empty() {
        lines.push(format!("    Unsupported:   {}", unsupported.join(", ")));
    }
    lines
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let config = match config_from_cli(cli) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("nats-rs: {error}");
            std::process::exit(2);
        }
    };
    let feature_flags = config.feature_flags.clone();
    let server = match Server::start(config).await {
        Ok(server) => server,
        Err(error) => {
            eprintln!("nats-rs: failed to start: {error}");
            std::process::exit(1);
        }
    };
    eprintln!(
        "[INF] Starting nats-rs {NATS_RS_VERSION} (protocol target nats-server {TARGET_NATS_VERSION})"
    );
    eprintln!(
        "[INF] Listening for client connections on {}",
        server.local_addr()
    );
    for line in feature_flag_log_lines(&feature_flags) {
        eprintln!("[INF]{line}");
    }
    eprintln!("[INF] Server is ready");
    termination_signal().await;
    eprintln!("[INF] Initiating shutdown");
    server.shutdown().await;
    eprintln!("[INF] Server exiting");
}
