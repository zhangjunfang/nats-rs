use std::io;
use std::net::IpAddr;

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
    #[arg(short = 'a', long = "addr", default_value = "0.0.0.0")]
    addr: IpAddr,

    /// Client port. -1 selects an available random port.
    #[arg(
        short = 'p',
        long = "port",
        default_value_t = 4222,
        allow_hyphen_values = true
    )]
    port: i32,

    /// Server name reported in INFO. Defaults to the generated server ID.
    #[arg(short = 'n', long = "name")]
    name: Option<String>,

    /// Maximum payload bytes accepted from a client.
    #[arg(long = "max_payload", default_value_t = 1024 * 1024)]
    max_payload: usize,

    /// Maximum control-line argument bytes.
    #[arg(long = "max_control_line", default_value_t = 4096)]
    max_control_line: usize,

    /// Maximum CONNECT argument bytes.
    #[arg(long = "max_connect_line", default_value_t = 64 * 1024)]
    max_connect_line: usize,
}

fn config_from_cli(cli: Cli) -> io::Result<ServerConfig> {
    let port = match cli.port {
        -1 => 0,
        value @ 0..=65535 => value as u16,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "port must be -1 or between 0 and 65535",
            ));
        }
    };
    Ok(ServerConfig {
        addr: cli.addr,
        port,
        server_name: cli.name,
        max_payload: cli.max_payload,
        max_control_line: cli.max_control_line,
        max_connect_line: cli.max_connect_line,
    })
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
