//! nats-rs: a Rust implementation targeting nats-server v2.15.4 behavior.

mod conf;
mod config;
mod nkey;
mod protocol;
mod server;
mod subject;
mod sublist;
mod tls;
mod websocket;

pub use config::{
    NkeyUserConfig, PermissionsConfig, ServerConfig, SubjectPermission, TlsConfig, UserConfig,
    WebsocketConfig, WriteTimeoutPolicy,
};
pub use server::{NATS_RS_VERSION, RunningServer, Server, TARGET_NATS_VERSION};
pub use subject::{is_valid_literal_subject, is_valid_publish_subject, is_valid_subject};
