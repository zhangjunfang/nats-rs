use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures_util::StreamExt;
use nats_rs::{RunningServer, Server, ServerConfig, WebsocketConfig};
use nkeys::KeyPair;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn configured(public_key: &str, no_auth_user: Option<&str>) -> ServerConfig {
    let mut config = ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        http_port: -1,
        ..ServerConfig::default()
    };
    let no_auth = no_auth_user
        .map(|name| format!("no_auth_user: \"{name}\"\n"))
        .unwrap_or_default();
    config
        .apply_config_text(&format!(
            r#"{no_auth}
            authorization {{
                users: [
                    {{
                        nkey: "{public_key}"
                        permissions: {{
                            publish: [">"]
                            subscribe: [">"]
                        }}
                    }}
                ]
            }}
            "#
        ))
        .unwrap();
    config
}

async fn start(key_pair: &KeyPair, no_auth_user: Option<&str>) -> (RunningServer, u16) {
    let public_key = key_pair.public_key();
    let server = Server::start(configured(&public_key, no_auth_user))
        .await
        .unwrap();
    let port = server.addr().port();
    (server, port)
}

async fn http_json(port: u16, path: &str) -> Value {
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .unwrap();
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let text = String::from_utf8(response).unwrap();
    let (_, body) = text.split_once("\r\n\r\n").unwrap();
    serde_json::from_str(body).unwrap()
}

async fn read_raw_line(stream: &mut TcpStream) -> String {
    let mut line = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(3), stream.read(&mut byte))
            .await
            .expect("line timeout")
            .unwrap();
        assert_eq!(n, 1, "connection closed before a complete line");
        line.push(byte[0]);
        if byte[0] == b'\n' {
            return String::from_utf8(line).unwrap();
        }
    }
}

async fn raw_info(stream: &mut TcpStream) -> (Value, String) {
    let line = read_raw_line(stream).await;
    let json = line.strip_prefix("INFO ").expect("INFO response").trim();
    let info: Value = serde_json::from_str(json).unwrap();
    let nonce = info
        .get("nonce")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    (info, nonce)
}

async fn raw_connect_outcome(
    port: u16,
    nkey: &str,
    signer: Option<&KeyPair>,
    sign_actual_nonce: bool,
) -> String {
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .unwrap();
    let (_, nonce) = raw_info(&mut stream).await;
    let mut connect = json!({
        "verbose": false,
        "pedantic": false,
        "protocol": 0,
        "nkey": nkey,
    });
    if let Some(signer) = signer {
        let input = if sign_actual_nonce {
            nonce.as_bytes().to_vec()
        } else {
            b"wrong-nonce".to_vec()
        };
        let signature = URL_SAFE_NO_PAD.encode(signer.sign(&input).unwrap());
        connect["sig"] = Value::String(signature);
    }
    stream
        .write_all(format!("CONNECT {connect}\r\nPING\r\n").as_bytes())
        .await
        .unwrap();
    loop {
        let line = read_raw_line(&mut stream).await;
        let trimmed = line.trim();
        if !trimmed.is_empty() {
            return trimmed.to_owned();
        }
    }
}

async fn raw_userpass_outcome(port: u16) -> String {
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .unwrap();
    let _ = raw_info(&mut stream).await;
    stream
        .write_all(
            b"CONNECT {\"verbose\":false,\"pedantic\":false,\"user\":\"alice\",\"pass\":\"secret\"}\r\nPING\r\n",
        )
        .await
        .unwrap();
    read_raw_line(&mut stream).await.trim().to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn official_async_nats_connects_with_configured_nkey_and_permissions() {
    let key_pair = KeyPair::new_user();
    let public_key = key_pair.public_key();
    let seed = key_pair.seed().unwrap();
    let (server, port) = start(&key_pair, None).await;

    let client = async_nats::ConnectOptions::with_nkey(seed)
        .connect(format!("nats://127.0.0.1:{port}"))
        .await
        .expect("official async-nats nkey client connects");
    let mut subscription = client.subscribe("orders.new").await.unwrap();
    client.flush().await.unwrap();
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("X-NKey", "verified");
    client
        .publish_with_headers("orders.new", headers, "hello".into())
        .await
        .unwrap();
    client.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), subscription.next())
        .await
        .unwrap()
        .expect("nkey-authenticated subscription receives message");
    assert_eq!(message.payload.as_ref(), b"hello");
    assert_eq!(
        message
            .headers
            .as_ref()
            .unwrap()
            .get("X-NKey")
            .unwrap()
            .as_str(),
        "verified"
    );

    let monitor = server.monitor_addr().unwrap();
    let connz = http_json(monitor.port(), "/connz?auth=1").await;
    assert_eq!(connz["num_connections"], 1);
    assert_eq!(
        connz["connections"][0]["authorized_user"].as_str(),
        Some(public_key.as_str())
    );
    let varz = http_json(monitor.port(), "/varz").await;
    assert_eq!(varz["auth_required"], true);

    client.flush().await.unwrap();
    drop(client);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nkey_no_auth_user_accepts_unauthenticated_client_with_nkey_permissions() {
    let key_pair = KeyPair::new_user();
    let public_key = key_pair.public_key();
    let (server, port) = start(&key_pair, Some(&public_key)).await;

    let client = async_nats::ConnectOptions::new()
        .connect(format!("nats://127.0.0.1:{port}"))
        .await
        .expect("no_auth_user nkey fallback authenticates");
    let mut subscription = client.subscribe("orders.guest").await.unwrap();
    client.flush().await.unwrap();
    client
        .publish("orders.guest", "guest-message".into())
        .await
        .unwrap();
    client.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), subscription.next())
        .await
        .unwrap()
        .expect("message delivered");
    assert_eq!(message.payload.as_ref(), b"guest-message");

    let connz = http_json(server.monitor_addr().unwrap().port(), "/connz?auth=1").await;
    assert_eq!(
        connz["connections"][0]["authorized_user"].as_str(),
        Some(public_key.as_str())
    );
    client.flush().await.unwrap();
    drop(client);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn official_async_nats_nkey_works_over_websocket_transport() {
    let key_pair = KeyPair::new_user();
    let public_key = key_pair.public_key();
    let seed = key_pair.seed().unwrap();
    let mut config = configured(&public_key, None);
    config.websocket = Some(WebsocketConfig {
        host: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: -1,
        no_tls: true,
        compression: false,
        handshake_timeout: Duration::from_secs(2),
        ..WebsocketConfig::default()
    });
    let server = Server::start(config).await.unwrap();
    let websocket_port = server.websocket_addr().unwrap().port();
    let client = async_nats::ConnectOptions::with_nkey(seed)
        .connect(format!("ws://127.0.0.1:{websocket_port}"))
        .await
        .expect("NKey authentication over WebSocket");
    let mut subscription = client.subscribe("orders.ws").await.unwrap();
    client.flush().await.unwrap();
    client.publish("orders.ws", "ws-nkey".into()).await.unwrap();
    client.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), subscription.next())
        .await
        .unwrap()
        .expect("message delivered over WebSocket with NKey auth");
    assert_eq!(message.payload.as_ref(), b"ws-nkey");
    let connz = http_json(server.monitor_addr().unwrap().port(), "/connz?auth=1").await;
    assert_eq!(
        connz["connections"][0]["authorized_user"].as_str(),
        Some(public_key.as_str())
    );
    client.flush().await.unwrap();
    drop(client);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nkey_rejects_missing_invalid_and_unknown_signatures_with_authorization_violation() {
    let key_pair = KeyPair::new_user();
    let public_key = key_pair.public_key();
    let unknown = KeyPair::new_user();
    let (server, port) = start(&key_pair, None).await;

    assert_eq!(
        raw_connect_outcome(port, &public_key, Some(&key_pair), true).await,
        "PONG"
    );
    for outcome in [
        raw_connect_outcome(port, &public_key, None, true).await,
        raw_connect_outcome(port, &public_key, Some(&key_pair), false).await,
        raw_connect_outcome(port, &unknown.public_key(), Some(&unknown), true).await,
    ] {
        assert_eq!(outcome, "-ERR 'Authorization Violation'");
    }

    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .unwrap();
    let (info, nonce) = raw_info(&mut stream).await;
    assert_eq!(info["auth_required"], true);
    assert_eq!(nonce.len(), 15);
    assert!(
        nonce
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    );
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .unwrap();
    let _ = raw_info(&mut stream).await;
    stream
        .write_all(
            b"CONNECT {\"verbose\":false,\"pedantic\":false,\"user\":\"alice\",\"pass\":\"secret\"}\r\nPING\r\n",
        )
        .await
        .unwrap();
    assert_eq!(
        read_raw_line(&mut stream).await.trim(),
        "-ERR 'Authorization Violation'"
    );
    server.shutdown().await;
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    listener.local_addr().unwrap().port()
}

async fn wait_for_port(port: u16, child: Option<&mut Child>) {
    let mut child = child;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(state) = child
            .as_deref_mut()
            .and_then(|child| child.try_wait().ok())
            .flatten()
        {
            panic!("reference nats-server exited before listening: {state}");
        }
        if TcpStream::connect((Ipv4Addr::LOCALHOST, port))
            .await
            .is_ok()
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "port {port} did not open within 10s"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

struct ReferenceServer {
    child: Child,
    directory: PathBuf,
}

impl Drop for ReferenceServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

async fn nkey_scenario(port: u16, monitor_port: u16, key_pair: &KeyPair) -> Vec<Value> {
    let public_key = key_pair.public_key();
    let seed = key_pair.seed().unwrap();
    let unknown = KeyPair::new_user();
    let client = async_nats::ConnectOptions::with_nkey(seed.clone())
        .connect(format!("nats://127.0.0.1:{port}"))
        .await
        .expect("official async-nats nkey client connects");
    let mut events = Vec::new();

    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .unwrap();
    let (info, nonce) = raw_info(&mut stream).await;
    events.push(json!({
        "event": "info",
        "version": info["version"],
        "proto": info["proto"],
        "headers": info["headers"],
        "auth_required": info["auth_required"],
        "nonce_len": nonce.len(),
        "nonce_is_base64url": nonce.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
    }));

    let mut subscription = client.subscribe("orders.>").await.unwrap();
    client.flush().await.unwrap();
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("X-Diff", "nkey");
    client
        .publish_with_headers("orders.diff", headers, "hello".into())
        .await
        .unwrap();
    client.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), subscription.next())
        .await
        .unwrap()
        .expect("pubsub message");
    events.push(json!({
        "event": "pubsub",
        "subject": message.subject.as_str(),
        "payload": String::from_utf8_lossy(&message.payload),
        "header": message.headers.as_ref().unwrap().get("X-Diff").unwrap().as_str(),
        "has_reply": message.reply.is_some(),
    }));

    let mut service = client.subscribe("orders.echo").await.unwrap();
    client.flush().await.unwrap();
    let responder = client.clone();
    let service_task = tokio::spawn(async move {
        while let Some(message) = service.next().await {
            if let Some(reply) = message.reply {
                let _ = responder.publish(reply, message.payload).await;
            }
        }
    });
    let response = tokio::time::timeout(
        Duration::from_secs(3),
        client.request("orders.echo", "ping".into()),
    )
    .await
    .unwrap()
    .expect("request reply");
    events.push(json!({
        "event": "request_reply",
        "payload": String::from_utf8_lossy(&response.payload),
        "has_status": response.status.is_some(),
    }));

    let connz = http_json(monitor_port, "/connz?auth=1").await;
    events.push(json!({
        "event": "connz",
        "authorized_user": connz["connections"][0]["authorized_user"],
        "num_connections_is_positive": connz["num_connections"].as_u64().is_some_and(|n| n >= 1),
    }));
    let varz = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "varz_auth_required",
        "auth_required": varz["auth_required"],
    }));

    events.push(json!({
        "event": "missing_signature",
        "outcome": raw_connect_outcome(port, &public_key, None, true).await,
    }));
    events.push(json!({
        "event": "invalid_signature",
        "outcome": raw_connect_outcome(port, &public_key, Some(key_pair), false).await,
    }));
    events.push(json!({
        "event": "unknown_nkey",
        "outcome": raw_connect_outcome(port, &unknown.public_key(), Some(&unknown), true).await,
    }));
    events.push(json!({
        "event": "wrong_userpass_on_nkey_only_server",
        "outcome": raw_userpass_outcome(port).await,
    }));

    service_task.abort();
    client.flush().await.unwrap();
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn official_async_nats_nkey_auth_matches_reference_nats_server() {
    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping nkey reference differential");
        return;
    };
    let reference = PathBuf::from(reference);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );

    let key_pair = KeyPair::new_user();
    let public_key = key_pair.public_key();
    let reference_port = free_port();
    let reference_monitor = free_port();
    let candidate_port = free_port();
    let candidate_monitor = free_port();
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("nkey-differential-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let config_path = directory.join("reference.conf");
    let config_text = format!(
        r#"host: "127.0.0.1"
port: {reference_port}
http_port: {reference_monitor}
authorization {{
  users: [ {{ nkey: "{public_key}", permissions: {{ publish: [">"], subscribe: [">"] }} }} ]
}}
"#
    );
    std::fs::write(&config_path, &config_text).unwrap();
    let child = Command::new(&reference)
        .arg("-c")
        .arg(&config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn reference nats-server");
    let mut reference_server = ReferenceServer { child, directory };
    wait_for_port(reference_port, Some(&mut reference_server.child)).await;
    wait_for_port(reference_monitor, Some(&mut reference_server.child)).await;

    let mut candidate_config = ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: candidate_port,
        http_port: i64::from(candidate_monitor),
        ..ServerConfig::default()
    };
    candidate_config
        .apply_config_text(&format!(
            r#"host: "127.0.0.1"
port: {candidate_port}
http_port: {candidate_monitor}
authorization {{
  users: [ {{ nkey: "{public_key}", permissions: {{ publish: [">"], subscribe: [">"] }} }} ]
}}
"#
        ))
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate nkey server");
    wait_for_port(candidate_monitor, None).await;

    let reference_events = nkey_scenario(reference_port, reference_monitor, &key_pair).await;
    let candidate_events = nkey_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
        &key_pair,
    )
    .await;
    assert_eq!(
        candidate_events, reference_events,
        "candidate nkey transcript differs from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}
