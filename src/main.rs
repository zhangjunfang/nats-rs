use std::io;
use std::net::IpAddr;
use std::path::PathBuf;

use clap::Parser;
use nats_rs::{NATS_RS_VERSION, Server, ServerConfig, TARGET_NATS_VERSION};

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
    eprintln!("[INF] Server is ready");
    termination_signal().await;
    eprintln!("[INF] Initiating shutdown");
    server.shutdown().await;
    eprintln!("[INF] Server exiting");
}
