use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use futures_util::StreamExt;
use nats_rs::{RunningServer, Server, ServerConfig, TlsConfig, WebsocketConfig};
use rcgen::{CertificateParams, DnType, ExtendedKeyUsagePurpose, KeyPair};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn websocket_server(no_tls: bool, compression: bool) -> ServerConfig {
    ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        websocket: Some(WebsocketConfig {
            host: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: -1,
            no_tls,
            compression,
            handshake_timeout: Duration::from_secs(2),
            ..WebsocketConfig::default()
        }),
        ..ServerConfig::default()
    }
}

async fn start_websocket_server() -> (RunningServer, u16) {
    let server = Server::start(websocket_server(true, false))
        .await
        .expect("start candidate websocket listener");
    let addr = server.websocket_addr().expect("websocket listener bound");
    (server, addr.port())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn official_async_nats_websocket_pubsub_request_reply_and_large_payload() {
    let (server, port) = start_websocket_server().await;
    let client = async_nats::ConnectOptions::new()
        .connect(format!("ws://127.0.0.1:{port}"))
        .await
        .expect("official async-nats websocket client connects");

    let mut subscription = client.subscribe("orders.*").await.unwrap();
    client.flush().await.unwrap();
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("X-Test", "websocket");
    client
        .publish_with_headers("orders.created", headers, "hello".into())
        .await
        .unwrap();
    client.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), subscription.next())
        .await
        .unwrap()
        .expect("message delivered over websocket");
    assert_eq!(message.subject.as_str(), "orders.created");
    assert_eq!(message.payload.as_ref(), b"hello");
    assert_eq!(
        message
            .headers
            .as_ref()
            .unwrap()
            .get("X-Test")
            .unwrap()
            .as_str(),
        "websocket"
    );

    let large = vec![0x5Au8; 600_000];
    client
        .publish("orders.large", large.clone().into())
        .await
        .unwrap();
    client.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(5), subscription.next())
        .await
        .unwrap()
        .expect("large message delivered over websocket");
    assert_eq!(message.subject.as_str(), "orders.large");
    assert_eq!(message.payload.as_ref(), large.as_slice());

    let mut service = client.subscribe("svc.echo").await.unwrap();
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
        client.request("svc.echo", "ping".into()),
    )
    .await
    .unwrap()
    .expect("request receives a reply over websocket");
    assert_eq!(response.payload.as_ref(), b"ping");
    let error = tokio::time::timeout(
        Duration::from_secs(3),
        client.request("nobody.listens", "x".into()),
    )
    .await
    .unwrap()
    .expect_err("missing responder returns no responders error");
    assert!(matches!(
        error.kind(),
        async_nats::RequestErrorKind::NoResponders
    ));

    service_task.abort();
    client.flush().await.unwrap();
    drop(client);
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_startup_requires_tls_or_no_tls_and_rejects_compression() {
    let error = Server::start(websocket_server(false, false))
        .await
        .err()
        .expect("plaintext websocket without no_tls must fail");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert_eq!(error.to_string(), "websocket requires TLS configuration");

    let error = Server::start(websocket_server(true, true))
        .await
        .err()
        .expect("compression must be rejected rather than silently ignored");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(error.to_string().contains("compression"));
}

const RAW_KEY: &str = "dGhlIHNhbXBsZSBub25jZQ==";

fn upgrade_request(port: u16, extra: &str) -> String {
    format!(
        "GET / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {RAW_KEY}\r\nSec-WebSocket-Version: 13\r\n{extra}\r\n"
    )
}

async fn read_http_head(stream: &mut TcpStream) -> String {
    let mut buffer = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(3), stream.read(&mut byte))
            .await
            .expect("http read timeout")
            .unwrap();
        assert!(n > 0, "connection closed before HTTP headers");
        buffer.extend_from_slice(&byte[..n]);
        if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
            return String::from_utf8(buffer).unwrap();
        }
    }
}

async fn raw_http(port: u16, request: &str) -> String {
    let mut stream = TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], port)))
        .await
        .unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    String::from_utf8(response).unwrap()
}

async fn raw_websocket(port: u16, extra: &str) -> (TcpStream, String) {
    let mut stream = TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], port)))
        .await
        .unwrap();
    stream
        .write_all(upgrade_request(port, extra).as_bytes())
        .await
        .unwrap();
    let head = read_http_head(&mut stream).await;
    (stream, head)
}

async fn read_frame(stream: &mut TcpStream) -> (bool, u8, Vec<u8>) {
    let mut header = [0u8; 2];
    tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut header))
        .await
        .expect("frame header timeout")
        .unwrap();
    let final_frame = header[0] & 0x80 != 0;
    let opcode = header[0] & 0x0F;
    let masked = header[1] & 0x80 != 0;
    assert!(!masked, "server frames must not be masked");
    let mut length = u64::from(header[1] & 0x7F);
    if length == 126 {
        let mut extended = [0u8; 2];
        stream.read_exact(&mut extended).await.unwrap();
        length = u64::from(u16::from_be_bytes(extended));
    } else if length == 127 {
        let mut extended = [0u8; 8];
        stream.read_exact(&mut extended).await.unwrap();
        length = u64::from_be_bytes(extended);
    }
    let mut payload = vec![0u8; length as usize];
    stream.read_exact(&mut payload).await.unwrap();
    (final_frame, opcode, payload)
}

async fn send_frame(
    stream: &mut TcpStream,
    final_frame: bool,
    opcode: u8,
    mask: Option<[u8; 4]>,
    payload: &[u8],
) {
    let mut frame = vec![(u8::from(final_frame) << 7) | opcode];
    let mask_bit = if mask.is_some() { 0x80 } else { 0 };
    if payload.len() < 126 {
        frame.push(mask_bit | payload.len() as u8);
    } else {
        frame.push(mask_bit | 126);
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    }
    let payload = if let Some(key) = mask {
        frame.extend_from_slice(&key);
        payload
            .iter()
            .enumerate()
            .map(|(index, byte)| byte ^ key[index % 4])
            .collect()
    } else {
        payload.to_vec()
    };
    frame.extend_from_slice(&payload);
    stream.write_all(&frame).await.unwrap();
}

async fn read_server_bytes_until(stream: &mut TcpStream, needle: &[u8]) -> Vec<u8> {
    let mut received = Vec::new();
    loop {
        let (final_frame, opcode, payload) = read_frame(stream).await;
        assert!(final_frame);
        assert_eq!(opcode, 0x2, "expected binary server frame");
        received.extend_from_slice(&payload);
        if received
            .windows(needle.len())
            .any(|window| window == needle)
        {
            return received;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_websocket_handshake_rejects_invalid_requests_and_unmasked_frames() {
    let (server, port) = start_websocket_server().await;
    let cases = [
        (
            format!(
                "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nSec-WebSocket-Key: {RAW_KEY}\r\nSec-WebSocket-Version: 13\r\n\r\n"
            ),
            400,
        ),
        (
            upgrade_request(port, "")
                .replace("Sec-WebSocket-Version: 13", "Sec-WebSocket-Version: 12"),
            400,
        ),
        (
            upgrade_request(port, "").replace(RAW_KEY, "not-base64!!"),
            400,
        ),
        (upgrade_request(port, "").replacen("GET ", "POST ", 1), 405),
    ];
    for (request, expected) in cases {
        let response = raw_http(port, &request).await;
        assert!(
            response.starts_with(&format!("HTTP/1.1 {expected} ")),
            "response was {response:?}"
        );
        assert!(response.contains("Sec-Websocket-Version: 13\r\n"));
    }

    let (mut stream, head) = raw_websocket(port, "").await;
    assert!(head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"));
    assert!(head.contains("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"));
    let _ = read_server_bytes_until(&mut stream, b"\"version\":\"2.15.4\"").await;
    send_frame(&mut stream, true, 0x1, None, b"PING\r\n").await;
    let (_, opcode, payload) = read_frame(&mut stream).await;
    assert_eq!(opcode, 0x8, "unmasked client frame triggers a close frame");
    assert_eq!(&payload[..2], &1002u16.to_be_bytes());
    assert_eq!(&payload[2..], b"mask bit missing");

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_websocket_supports_no_masking_fragmentation_ping_and_close() {
    let (server, port) = start_websocket_server().await;
    let (mut stream, head) = raw_websocket(port, "Nats-No-Masking: true\r\n").await;
    assert!(head.contains("Nats-No-Masking: true\r\n"));
    let _ = read_server_bytes_until(&mut stream, b"\"version\":\"2.15.4\"").await;

    let connect =
        b"CONNECT {\"verbose\":false,\"pedantic\":false,\"protocol\":1,\"headers\":true}\r\n";
    send_frame(&mut stream, true, 0x2, None, connect).await;
    send_frame(&mut stream, false, 0x2, None, b"PI").await;
    send_frame(&mut stream, true, 0x0, None, b"NG\r\n").await;
    let _ = read_server_bytes_until(&mut stream, b"PONG\r\n").await;

    send_frame(&mut stream, true, 0x9, None, b"abc").await;
    let (_, opcode, payload) = read_frame(&mut stream).await;
    assert_eq!(opcode, 0xA);
    assert_eq!(payload, b"abc");

    let mut close = 1000u16.to_be_bytes().to_vec();
    close.extend_from_slice(b"bye");
    send_frame(&mut stream, true, 0x8, None, &close).await;
    let (_, opcode, payload) = read_frame(&mut stream).await;
    assert_eq!(opcode, 0x8);
    assert_eq!(payload, close);

    server.shutdown().await;
}

async fn start_websocket_with(mutate: impl FnOnce(&mut WebsocketConfig)) -> (RunningServer, u16) {
    let mut config = websocket_server(true, false);
    mutate(config.websocket.as_mut().unwrap());
    let server = Server::start(config).await.unwrap();
    let port = server.websocket_addr().unwrap().port();
    (server, port)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_same_origin_requires_origin_to_match_request_host() {
    let (server, port) = start_websocket_with(|websocket| websocket.same_origin = true).await;
    let (_, head) = raw_websocket(port, &format!("Origin: http://127.0.0.1:{port}\r\n")).await;
    assert!(head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"));

    for origin in [
        format!("http://127.0.0.1:{}", port.wrapping_add(1)),
        format!("https://127.0.0.1:{port}"),
        format!("http://localhost:{port}"),
    ] {
        let (_, head) = raw_websocket(port, &format!("Origin: {origin}\r\n")).await;
        assert!(
            head.starts_with("HTTP/1.1 403 Forbidden\r\n"),
            "origin {origin} was accepted: {head:?}"
        );
        assert!(head.contains("Sec-Websocket-Version: 13\r\n"));
    }
    let (_, head) = raw_websocket(port, "").await;
    assert!(
        head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"),
        "missing Origin must be accepted by upstream behavior"
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_allowed_origins_match_scheme_host_and_port() {
    let (server, port) = start_websocket_with(|websocket| {
        websocket.allowed_origins = vec![
            "http://allowed.example".to_owned(),
            "https://secure.example:8443".to_owned(),
        ];
    })
    .await;
    for origin in [
        "http://allowed.example",
        "http://ALLOWED.example:80",
        "https://secure.example:8443",
    ] {
        let (_, head) = raw_websocket(port, &format!("Origin: {origin}\r\n")).await;
        assert!(
            head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"),
            "origin {origin} was rejected: {head:?}"
        );
    }
    for origin in [
        "http://allowed.example:8080",
        "https://allowed.example",
        "http://evil.example",
        "http://secure.example:8443",
    ] {
        let (_, head) = raw_websocket(port, &format!("Origin: {origin}\r\n")).await;
        assert!(
            head.starts_with("HTTP/1.1 403 Forbidden\r\n"),
            "origin {origin} was accepted: {head:?}"
        );
    }
    let (_, head) = raw_websocket(port, "Sec-Websocket-Origin: http://evil.example\r\n").await;
    assert!(head.starts_with("HTTP/1.1 403 Forbidden\r\n"));
    let (_, head) = raw_websocket(port, "").await;
    assert!(head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"));
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_custom_headers_are_emitted_and_invalid_config_is_rejected() {
    let (server, port) = start_websocket_with(|websocket| {
        websocket.headers = vec![
            ("X-Custom".to_owned(), "ws-header".to_owned()),
            ("Server".to_owned(), "nats-rs-ws".to_owned()),
        ];
        websocket.allowed_origins = vec!["http://allowed.example".to_owned()];
    })
    .await;
    let (_, head) = raw_websocket(port, "Origin: http://allowed.example\r\n").await;
    assert!(head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"));
    assert!(head.contains("X-Custom: ws-header\r\n"));
    assert!(head.contains("Server: nats-rs-ws\r\n"));
    let (_, head) = raw_websocket(port, "Origin: http://evil.example\r\n").await;
    assert!(head.starts_with("HTTP/1.1 403 Forbidden\r\n"));
    assert!(!head.contains("X-Custom:"));
    server.shutdown().await;

    let mut forbidden = websocket_server(true, false);
    forbidden
        .websocket
        .as_mut()
        .unwrap()
        .headers
        .push(("Connection".to_owned(), "close".to_owned()));
    let error = Server::start(forbidden).await.err().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert_eq!(
        error.to_string(),
        "websocket: invalid header \"Connection\" not allowed"
    );

    let mut prefixed = websocket_server(true, false);
    prefixed
        .websocket
        .as_mut()
        .unwrap()
        .headers
        .push(("Sec-WebSocket-Extensions".to_owned(), "x".to_owned()));
    let error = Server::start(prefixed).await.err().unwrap();
    assert!(
        error
            .to_string()
            .contains("\"Sec-WebSocket-\" prefix not allowed")
    );

    let mut bad_origin = websocket_server(true, false);
    bad_origin
        .websocket
        .as_mut()
        .unwrap()
        .allowed_origins
        .push("ftp://bad.example".to_owned());
    let error = Server::start(bad_origin).await.err().unwrap();
    assert!(error.to_string().contains("unable to parse allowed origin"));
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

async fn websocket_scenario(port: u16) -> Vec<Value> {
    let client = async_nats::ConnectOptions::new()
        .connect(format!("ws://127.0.0.1:{port}"))
        .await
        .expect("official async-nats websocket client connects");
    let mut events = Vec::new();

    let mut subscription = client.subscribe("ws.events").await.unwrap();
    client.flush().await.unwrap();
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("X-Diff", "yes");
    client
        .publish_with_headers("ws.events", headers, "hello".into())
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
        "header": message
            .headers
            .as_ref()
            .and_then(|headers| headers.get("X-Diff"))
            .map(|value| value.as_str()),
        "has_reply": message.reply.is_some(),
    }));

    let mut service = client.subscribe("ws.echo").await.unwrap();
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
        client.request("ws.echo", "ping".into()),
    )
    .await
    .unwrap()
    .expect("request reply");
    events.push(json!({
        "event": "request_reply",
        "payload": String::from_utf8_lossy(&response.payload),
        "has_reply": response.reply.is_some(),
        "has_status": response.status.is_some(),
    }));

    let error = tokio::time::timeout(
        Duration::from_secs(3),
        client.request("ws.nobody", "x".into()),
    )
    .await
    .unwrap()
    .expect_err("no responders");
    events.push(json!({
        "event": "no_responders",
        "error": error.kind().to_string(),
    }));

    let mut large_sub = client.subscribe("ws.large").await.unwrap();
    client.flush().await.unwrap();
    let payload: Vec<u8> = (0..300_000u32).map(|index| (index % 251) as u8).collect();
    client
        .publish("ws.large", payload.clone().into())
        .await
        .unwrap();
    client.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(5), large_sub.next())
        .await
        .unwrap()
        .expect("large message");
    events.push(json!({
        "event": "large_payload",
        "subject": message.subject.as_str(),
        "length": message.payload.len(),
        "checksum": message.payload.iter().map(|byte| u64::from(*byte)).sum::<u64>(),
        "first": message.payload.first(),
        "last": message.payload.last(),
    }));

    service_task.abort();
    client.flush().await.unwrap();
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn official_async_nats_websocket_client_matches_reference_nats_server() {
    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping reference WebSocket differential");
        return;
    };
    let reference = PathBuf::from(reference);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );

    let reference_client_port = free_port();
    let reference_websocket_port = free_port();
    let candidate_client_port = free_port();
    let candidate_websocket_port = free_port();
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "websocket-differential-{}-{reference_websocket_port}",
            std::process::id()
        ));
    std::fs::create_dir_all(&directory).unwrap();
    let config_path = directory.join("reference.conf");
    std::fs::write(
        &config_path,
        format!(
            "host: \"127.0.0.1\"\nport: {reference_client_port}\nserver_name: \"ws-diff\"\nwebsocket {{\n  host: \"127.0.0.1\"\n  port: {reference_websocket_port}\n  no_tls: true\n  handshake_timeout: \"2s\"\n}}\n"
        ),
    )
    .unwrap();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        format!(
            "host: \"127.0.0.1\"\nport: {candidate_client_port}\nserver_name: \"ws-diff\"\nwebsocket {{\n  host: \"127.0.0.1\"\n  port: {candidate_websocket_port}\n  no_tls: true\n  handshake_timeout: \"2s\"\n}}\n"
        ),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let child = Command::new(&reference)
        .arg("-c")
        .arg(&config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn reference nats-server");
    let mut reference_server = ReferenceServer { child, directory };
    wait_for_port(reference_client_port, Some(&mut reference_server.child)).await;
    wait_for_port(reference_websocket_port, Some(&mut reference_server.child)).await;

    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate websocket listener");

    let reference_events = websocket_scenario(reference_websocket_port).await;
    let candidate_events = websocket_scenario(candidate.websocket_addr().unwrap().port()).await;
    assert_eq!(
        candidate_events, reference_events,
        "candidate websocket transcript differs from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}

async fn websocket_http_probe(port: u16, extra: &str) -> Value {
    let (stream, head) = raw_websocket(port, extra).await;
    drop(stream);
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|status| status.parse::<u16>().ok())
        .expect("HTTP status line");
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    json!({
        "status": status,
        "x_custom": headers.get("x-custom"),
        "upgrade": headers.get("upgrade"),
        "connection": headers.get("connection"),
        "accept_present": headers.contains_key("sec-websocket-accept"),
        "version": headers.get("sec-websocket-version"),
        "content_type": headers.get("content-type"),
    })
}

async fn official_websocket_roundtrip(port: u16) -> String {
    let client = async_nats::ConnectOptions::new()
        .connect(format!("ws://127.0.0.1:{port}"))
        .await
        .expect("official async-nats connects without Origin");
    let mut subscription = client.subscribe("origin.events").await.unwrap();
    client.flush().await.unwrap();
    client.publish("origin.events", "ok".into()).await.unwrap();
    client.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), subscription.next())
        .await
        .unwrap()
        .expect("roundtrip message");
    let payload = String::from_utf8_lossy(&message.payload).into_owned();
    client.flush().await.unwrap();
    drop(client);
    payload
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_origin_and_custom_headers_match_reference_nats_server() {
    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping origin/header reference diff");
        return;
    };
    let reference = PathBuf::from(reference);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );

    let reference_client_port = free_port();
    let reference_websocket_port = free_port();
    let candidate_client_port = free_port();
    let candidate_websocket_port = free_port();
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "websocket-origin-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&directory).unwrap();
    let config_path = directory.join("reference.conf");
    std::fs::write(
        &config_path,
        format!(
            "host: \"127.0.0.1\"\nport: {reference_client_port}\nwebsocket {{\n  host: \"127.0.0.1\"\n  port: {reference_websocket_port}\n  no_tls: true\n  allowed_origins: [\"http://allowed.example\"]\n  headers: {{ \"X-Custom\": \"ws-diff\" }}\n}}\n"
        ),
    )
    .unwrap();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        format!(
            "host: \"127.0.0.1\"\nport: {candidate_client_port}\nwebsocket {{\n  host: \"127.0.0.1\"\n  port: {candidate_websocket_port}\n  no_tls: true\n  allowed_origins: [\"http://allowed.example\"]\n  headers: {{ \"X-Custom\": \"ws-diff\" }}\n}}\n"
        ),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let child = Command::new(&reference)
        .arg("-c")
        .arg(&config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn reference nats-server");
    let mut reference_server = ReferenceServer { child, directory };
    wait_for_port(reference_client_port, Some(&mut reference_server.child)).await;
    wait_for_port(reference_websocket_port, Some(&mut reference_server.child)).await;
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate websocket listener");
    let candidate_websocket_port = candidate.websocket_addr().unwrap().port();

    let mut reference_events = Vec::new();
    let mut candidate_events = Vec::new();
    for origin in [
        None,
        Some("http://allowed.example"),
        Some("http://allowed.example:80"),
        Some("https://allowed.example"),
        Some("http://evil.example"),
        Some("http://allowed.example:8080"),
    ] {
        let extra = origin
            .map(|origin| format!("Origin: {origin}\r\n"))
            .unwrap_or_default();
        reference_events.push(json!({
            "origin": origin,
            "probe": websocket_http_probe(reference_websocket_port, &extra).await,
        }));
        candidate_events.push(json!({
            "origin": origin,
            "probe": websocket_http_probe(candidate_websocket_port, &extra).await,
        }));
    }
    let legacy_origin = "Sec-Websocket-Origin: http://evil.example\r\n";
    reference_events.push(json!({
        "event": "sec_websocket_origin_fallback",
        "probe": websocket_http_probe(reference_websocket_port, legacy_origin).await,
    }));
    candidate_events.push(json!({
        "event": "sec_websocket_origin_fallback",
        "probe": websocket_http_probe(candidate_websocket_port, legacy_origin).await,
    }));
    reference_events.push(json!({
        "event": "official_async_nats_roundtrip",
        "payload": official_websocket_roundtrip(reference_websocket_port).await,
    }));
    candidate_events.push(json!({
        "event": "official_async_nats_roundtrip",
        "payload": official_websocket_roundtrip(candidate_websocket_port).await,
    }));
    assert_eq!(
        candidate_events, reference_events,
        "candidate origin/header behavior differs from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn official_async_nats_wss_client_uses_tls_websocket_listener() {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("websocket-tls-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let cert_path = directory.join("server.pem");
    let key_path = directory.join("server.key");
    let key = KeyPair::generate().unwrap();
    let mut params =
        CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()]).unwrap();
    params
        .distinguished_name
        .push(DnType::CommonName, "localhost");
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let cert = params.self_signed(&key).unwrap();
    std::fs::write(&cert_path, cert.pem()).unwrap();
    std::fs::write(&key_path, key.serialize_pem()).unwrap();

    let server = Server::start(ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        tls: Some(TlsConfig {
            cert_file: cert_path.clone(),
            key_file: key_path,
            ca_file: None,
            verify_client: false,
            handshake_first: false,
            timeout: Duration::from_secs(2),
        }),
        websocket: Some(WebsocketConfig {
            host: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: -1,
            no_tls: false,
            compression: false,
            handshake_timeout: Duration::from_secs(2),
            ..WebsocketConfig::default()
        }),
        ..ServerConfig::default()
    })
    .await
    .expect("start TLS websocket listener");
    let port = server.websocket_addr().unwrap().port();

    let client = async_nats::ConnectOptions::new()
        .add_root_certificates(cert_path.clone())
        .connect(format!("wss://localhost:{port}"))
        .await
        .expect("official async-nats wss client connects");
    let mut subscription = client.subscribe("wss.events").await.unwrap();
    client.flush().await.unwrap();
    client.publish("wss.events", "secure".into()).await.unwrap();
    client.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), subscription.next())
        .await
        .unwrap()
        .expect("message delivered over wss");
    assert_eq!(message.subject.as_str(), "wss.events");
    assert_eq!(message.payload.as_ref(), b"secure");

    drop(client);
    server.shutdown().await;
    let _ = std::fs::remove_dir_all(&directory);
}
