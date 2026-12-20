use std::net::{IpAddr, Ipv4Addr};

/// Runtime options for the v0.1 core-protocol server.
///
/// Defaults follow `server/const.go` and `server/opts.go` in nats-server
/// v2.15.4: `0.0.0.0:4222`, 1 MiB payload, 4 KiB control line and 64 KiB
/// CONNECT line.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub addr: IpAddr,
    pub port: u16,
    pub server_name: Option<String>,
    pub max_payload: usize,
    pub max_control_line: usize,
    pub max_connect_line: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            addr: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            port: 4222,
            server_name: None,
            max_payload: 1024 * 1024,
            max_control_line: 4096,
            max_connect_line: 64 * 1024,
        }
    }
}
