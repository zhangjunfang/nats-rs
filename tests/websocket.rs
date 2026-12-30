use std::collections::BTreeMap;
use std::io::{Read as _, Write as _};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use bytes::Bytes;
use flate2::Compression as FlateCompression;
use flate2::read::DeflateDecoder;
use flate2::write::DeflateEncoder;
use futures_util::{StreamExt, TryStreamExt};
use nats_rs::{RunningServer, Server, ServerConfig, TlsConfig, WebsocketConfig};
use nkeys::KeyPair as NkeyKeyPair;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose, SanType,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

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
async fn websocket_startup_requires_tls_or_no_tls_and_allows_compression() {
    let error = Server::start(websocket_server(false, false))
        .await
        .err()
        .expect("plaintext websocket without no_tls must fail");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert_eq!(error.to_string(), "websocket requires TLS configuration");

    let mut global_tls_only = websocket_server(false, false);
    global_tls_only.tls = Some(TlsConfig {
        cert_file: PathBuf::from("unused-cert.pem"),
        key_file: PathBuf::from("unused-key.pem"),
        ca_file: None,
        verify_client: false,
        verify_optional: false,
        pinned_certs: Vec::new(),
        map: false,
        handshake_first: false,
        handshake_first_fallback: Duration::ZERO,
        min_version: None,
        cipher_suites: None,
        allow_insecure_cipher_suites: false,
        timeout: Duration::from_secs(2),
    });
    let error = Server::start(global_tls_only)
        .await
        .err()
        .expect("global TLS must not satisfy the WebSocket TLS requirement");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert_eq!(error.to_string(), "websocket requires TLS configuration");

    let server = Server::start(websocket_server(true, true))
        .await
        .expect("compression-enabled WebSocket server starts");
    server.shutdown().await;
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

fn decode_chunked_body(mut remaining: &[u8]) -> Vec<u8> {
    let mut decoded = Vec::new();
    loop {
        let line_end = remaining
            .windows(2)
            .position(|window| window == b"\r\n")
            .expect("chunk size line");
        let size_line = std::str::from_utf8(&remaining[..line_end]).unwrap();
        let size = usize::from_str_radix(size_line.split(';').next().unwrap().trim(), 16)
            .expect("hexadecimal chunk size");
        remaining = &remaining[line_end + 2..];
        if size == 0 {
            return decoded;
        }
        assert!(remaining.len() >= size + 2, "truncated chunk body");
        decoded.extend_from_slice(&remaining[..size]);
        assert_eq!(&remaining[size..size + 2], b"\r\n");
        remaining = &remaining[size + 2..];
    }
}

async fn http_json(port: u16, path: &str) -> Value {
    let response = raw_http(
        port,
        &format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"),
    )
    .await;
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let body = if head
        .to_ascii_lowercase()
        .contains("\r\ntransfer-encoding: chunked")
    {
        decode_chunked_body(body.as_bytes())
    } else {
        body.as_bytes().to_vec()
    };
    serde_json::from_slice(&body).unwrap()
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

async fn read_frame_full(stream: &mut TcpStream) -> (bool, bool, u8, Vec<u8>) {
    let mut header = [0u8; 2];
    tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut header))
        .await
        .expect("frame header timeout")
        .unwrap();
    let final_frame = header[0] & 0x80 != 0;
    let rsv1 = header[0] & 0x40 != 0;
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
    (final_frame, rsv1, opcode, payload)
}

async fn read_frame(stream: &mut TcpStream) -> (bool, u8, Vec<u8>) {
    let (final_frame, _rsv1, opcode, payload) = read_frame_full(stream).await;
    (final_frame, opcode, payload)
}

const TEST_COMPRESS_LAST_BLOCK: [u8; 9] = [0x00, 0x00, 0xff, 0xff, 0x01, 0x00, 0x00, 0xff, 0xff];

fn test_deflate(payload: &[u8]) -> Vec<u8> {
    let mut encoder = DeflateEncoder::new(Vec::new(), FlateCompression::fast());
    encoder.write_all(payload).unwrap();
    encoder.flush().unwrap();
    let mut output = encoder.get_ref().clone();
    drop(encoder);
    if output.len() >= 4 && output[output.len() - 4..] == [0x00, 0x00, 0xff, 0xff] {
        output.truncate(output.len() - 4);
    }
    output
}

fn test_inflate(compressed: &[u8]) -> Vec<u8> {
    let mut data = compressed.to_vec();
    data.extend_from_slice(&TEST_COMPRESS_LAST_BLOCK);
    let mut decoder = DeflateDecoder::new(data.as_slice());
    let mut output = Vec::new();
    decoder.read_to_end(&mut output).unwrap();
    output
}

async fn read_decoded_server_until(stream: &mut TcpStream, needle: &[u8]) -> (Vec<u8>, Vec<bool>) {
    let mut received = Vec::new();
    let mut compressed_frames = Vec::new();
    loop {
        let (final_frame, rsv1, opcode, payload) = read_frame_full(stream).await;
        assert!(final_frame);
        assert_eq!(opcode, 0x2);
        compressed_frames.push(rsv1);
        if rsv1 {
            received.extend_from_slice(&test_inflate(&payload));
        } else {
            received.extend_from_slice(&payload);
        }
        if received
            .windows(needle.len())
            .any(|window| window == needle)
        {
            return (received, compressed_frames);
        }
    }
}

async fn send_compressed_message(stream: &mut TcpStream, payload: &[u8], fragmented: bool) {
    let compressed = test_deflate(payload);
    if fragmented {
        let split = compressed.len() / 2;
        send_frame_rsv1(stream, false, true, 0x2, None, &compressed[..split]).await;
        send_frame_rsv1(stream, true, false, 0x0, None, &compressed[split..]).await;
    } else {
        send_frame_rsv1(stream, true, true, 0x2, None, &compressed).await;
    }
}

async fn send_frame(
    stream: &mut TcpStream,
    final_frame: bool,
    opcode: u8,
    mask: Option<[u8; 4]>,
    payload: &[u8],
) {
    send_frame_rsv1(stream, final_frame, false, opcode, mask, payload).await;
}

async fn send_frame_rsv1(
    stream: &mut TcpStream,
    final_frame: bool,
    rsv1: bool,
    opcode: u8,
    mask: Option<[u8; 4]>,
    payload: &[u8],
) {
    let mut frame = vec![(u8::from(final_frame) << 7) | (u8::from(rsv1) << 6) | opcode];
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

async fn read_server_bytes_until_any(stream: &mut TcpStream, needles: &[&[u8]]) -> Vec<u8> {
    let mut received = Vec::new();
    loop {
        let (final_frame, opcode, payload) = read_frame(stream).await;
        assert!(final_frame);
        assert_eq!(opcode, 0x2, "expected binary server frame");
        received.extend_from_slice(&payload);
        if needles.iter().any(|needle| {
            received
                .windows(needle.len())
                .any(|window| window == *needle)
        }) {
            return received;
        }
    }
}

async fn read_plain_bytes_until(stream: &mut TcpStream, needle: &[u8]) -> Vec<u8> {
    let mut received = Vec::new();
    let mut chunk = [0u8; 1024];
    loop {
        let count = stream.read(&mut chunk).await.unwrap();
        assert!(count > 0, "TCP connection closed before expected bytes");
        received.extend_from_slice(&chunk[..count]);
        if received
            .windows(needle.len())
            .any(|window| window == needle)
        {
            return received;
        }
    }
}

async fn raw_tcp_ready(port: u16) -> (TcpStream, String) {
    let mut stream = TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], port)))
        .await
        .unwrap();
    let info = tokio::time::timeout(
        Duration::from_secs(3),
        read_plain_bytes_until(&mut stream, b"\"version\":\"2.15.4\""),
    )
    .await
    .expect("TCP INFO timeout");
    (stream, String::from_utf8_lossy(&info).into_owned())
}

async fn count_ws_pings_for_window(stream: &mut TcpStream, window: Duration) -> usize {
    let deadline = tokio::time::Instant::now() + window;
    let mut pings = 0;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return pings;
        }
        match tokio::time::timeout(remaining, read_frame_full(stream)).await {
            Ok((final_frame, rsv1, opcode, payload)) => {
                assert!(final_frame);
                if opcode == 0x8 {
                    return pings;
                }
                if opcode == 0x9 {
                    send_frame(stream, true, 0xA, None, &payload).await;
                    continue;
                }
                if opcode != 0x2 {
                    continue;
                }
                assert!(!rsv1, "compression was not negotiated for this test");
                let count = payload
                    .windows(b"PING\r\n".len())
                    .filter(|candidate| *candidate == b"PING\r\n")
                    .count();
                if count > 0 {
                    pings += count;
                    send_frame(stream, true, 0x2, None, b"PONG\r\n").await;
                }
            }
            Err(_) => return pings,
        }
    }
}

async fn raw_ws_ready(port: u16, handshake_extra: &str) -> (TcpStream, String) {
    let extra = format!("Nats-No-Masking: true\r\n{handshake_extra}");
    let (mut stream, head) = raw_websocket(port, &extra).await;
    assert!(
        head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"),
        "upgrade failed: {head:?}"
    );
    let info = read_server_bytes_until(&mut stream, b"\"version\":\"2.15.4\"").await;
    (stream, String::from_utf8_lossy(&info).into_owned())
}

async fn raw_ws_connect_outcome(
    port: u16,
    handshake_extra: &str,
    connect: &Value,
) -> (String, String) {
    let (mut stream, info) = raw_ws_ready(port, handshake_extra).await;
    send_frame(
        &mut stream,
        true,
        0x2,
        None,
        format!("CONNECT {connect}\r\nPING\r\n").as_bytes(),
    )
    .await;
    let received = read_server_bytes_until_any(
        &mut stream,
        &[
            b"PONG\r\n",
            b"Authorization Violation",
            b"Authentication Timeout",
        ],
    )
    .await;
    let outcome = if received.windows(4).any(|window| window == b"PONG") {
        "PONG"
    } else if received
        .windows(b"Authentication Timeout".len())
        .any(|window| window == b"Authentication Timeout")
    {
        "Authentication Timeout"
    } else {
        "Authorization Violation"
    };
    (outcome.to_owned(), info)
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
    config.http_port = -1;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_auth_override_requires_ws_credentials_without_affecting_tcp() {
    let mut config = websocket_server(true, false);
    config.http_port = -1;
    config.username = Some("global".to_owned());
    config.password = Some("globalpw".to_owned());
    {
        let websocket = config.websocket.as_mut().unwrap();
        websocket.username = Some("wsuser".to_owned());
        websocket.password = Some("wspw".to_owned());
    }
    let server = Server::start(config).await.unwrap();
    let port = server.websocket_addr().unwrap().port();
    let tcp = async_nats::ConnectOptions::new()
        .user_and_password("global".into(), "globalpw".into())
        .connect(format!("nats://127.0.0.1:{}", server.addr().port()))
        .await
        .expect("TCP uses global simple credentials");
    drop(tcp);
    let tcp_missing = async_nats::ConnectOptions::new()
        .connect(format!("nats://127.0.0.1:{}", server.addr().port()))
        .await
        .expect_err("TCP still requires global credentials");
    assert_eq!(
        format!("{:?}", tcp_missing.kind()),
        "AuthorizationViolation"
    );
    let error = async_nats::ConnectOptions::new()
        .user_and_password("wsuser".into(), "wspw".into())
        .connect(format!("nats://127.0.0.1:{}", server.addr().port()))
        .await
        .expect_err("WS-only credentials must not authenticate TCP");
    assert_eq!(format!("{:?}", error.kind()), "AuthorizationViolation");
    let global_on_ws = async_nats::ConnectOptions::new()
        .user_and_password("global".into(), "globalpw".into())
        .connect(format!("ws://127.0.0.1:{port}"))
        .await
        .expect_err("WS override replaces the global simple credentials");
    assert_eq!(
        format!("{:?}", global_on_ws.kind()),
        "AuthorizationViolation"
    );

    let missing = async_nats::ConnectOptions::new()
        .connect(format!("ws://127.0.0.1:{port}"))
        .await
        .expect_err("WS requires the override credentials");
    assert_eq!(format!("{:?}", missing.kind()), "AuthorizationViolation");
    let wrong = async_nats::ConnectOptions::new()
        .user_and_password("wsuser".into(), "wrong".into())
        .connect(format!("ws://127.0.0.1:{port}"))
        .await
        .expect_err("wrong WS password is rejected");
    assert_eq!(format!("{:?}", wrong.kind()), "AuthorizationViolation");
    let client = async_nats::ConnectOptions::new()
        .user_and_password("wsuser".into(), "wspw".into())
        .connect(format!("ws://127.0.0.1:{port}"))
        .await
        .expect("WS override credentials authenticate");
    let mut subscription = client.subscribe("ws.auth").await.unwrap();
    client.flush().await.unwrap();
    client.publish("ws.auth", "ok".into()).await.unwrap();
    client.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), subscription.next())
        .await
        .unwrap()
        .expect("WS message");
    assert_eq!(message.payload.as_ref(), b"ok");
    let connz = http_json(server.monitor_addr().unwrap().port(), "/connz?auth=1").await;
    assert_eq!(
        connz["connections"][0]["authorized_user"].as_str(),
        Some("wsuser")
    );
    client.flush().await.unwrap();
    drop(client);
    server.shutdown().await;

    let (token_server, token_port) = start_websocket_with(|websocket| {
        websocket.token = Some("wstoken".to_owned());
    })
    .await;
    let missing = async_nats::ConnectOptions::new()
        .connect(format!("ws://127.0.0.1:{token_port}"))
        .await
        .expect_err("WS token override requires the token");
    assert_eq!(format!("{:?}", missing.kind()), "AuthorizationViolation");
    let wrong = async_nats::ConnectOptions::new()
        .token("wrong".into())
        .connect(format!("ws://127.0.0.1:{token_port}"))
        .await
        .expect_err("wrong WS token is rejected");
    assert_eq!(format!("{:?}", wrong.kind()), "AuthorizationViolation");
    let token_client = async_nats::ConnectOptions::new()
        .token("wstoken".into())
        .connect(format!("ws://127.0.0.1:{token_port}"))
        .await
        .expect("WS token override authenticates");
    token_client.flush().await.unwrap();
    drop(token_client);
    let connz = http_json(token_server.monitor_addr().unwrap().port(), "/connz?auth=1").await;
    assert!(connz["connections"][0]["authorized_user"].is_null());
    token_server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_cookie_credentials_fill_missing_connect_fields_only() {
    let mut config = ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        http_port: -1,
        ..ServerConfig::default()
    };
    config
        .apply_config_text(
            r#"
            authorization { users: [ { user: "alice", password: "secret" } ] }
            websocket {
                host: "127.0.0.1"
                port: -1
                no_tls: true
                user_cookie: "nats_user"
                pass_cookie: "nats_pass"
            }
            "#,
        )
        .unwrap();
    let server = Server::start(config).await.unwrap();
    let port = server.websocket_addr().unwrap().port();
    let connect = json!({"verbose": false, "pedantic": false, "protocol": 1, "headers": true});
    let (mut cookie_stream, info) =
        raw_ws_ready(port, "Cookie: nats_user=alice; nats_pass=secret\r\n").await;
    assert!(info.contains("\"auth_required\":true"));
    send_frame(
        &mut cookie_stream,
        true,
        0x2,
        None,
        format!("CONNECT {connect}\r\nPING\r\n").as_bytes(),
    )
    .await;
    let received = read_server_bytes_until(&mut cookie_stream, b"PONG\r\n").await;
    assert!(received.windows(4).any(|window| window == b"PONG"));
    let connz = http_json(server.monitor_addr().unwrap().port(), "/connz?auth=1").await;
    assert_eq!(
        connz["connections"][0]["authorized_user"].as_str(),
        Some("alice")
    );
    drop(cookie_stream);
    let (outcome, _) = raw_ws_connect_outcome(
        port,
        "Cookie: nats_user=alice; nats_pass=wrong\r\n",
        &connect,
    )
    .await;
    assert_eq!(outcome, "Authorization Violation");
    let explicit = json!({
        "verbose": false, "pedantic": false, "protocol": 1, "headers": true,
        "user": "alice", "pass": "secret"
    });
    let (outcome, _) = raw_ws_connect_outcome(
        port,
        "Cookie: nats_user=evil; nats_pass=wrong\r\n",
        &explicit,
    )
    .await;
    assert_eq!(outcome, "PONG");
    let (outcome, _) = raw_ws_connect_outcome(port, "", &connect).await;
    assert_eq!(outcome, "Authorization Violation");
    server.shutdown().await;

    let mut token_config = ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        ..ServerConfig::default()
    };
    token_config
        .apply_config_text(
            r#"
            authorization { token: "tok123" }
            websocket {
                host: "127.0.0.1"
                port: -1
                no_tls: true
                token_cookie: "nats_token"
            }
            "#,
        )
        .unwrap();
    let token_server = Server::start(token_config).await.unwrap();
    let token_port = token_server.websocket_addr().unwrap().port();
    let (outcome, _) =
        raw_ws_connect_outcome(token_port, "Cookie: nats_token=tok123\r\n", &connect).await;
    assert_eq!(outcome, "PONG");
    let (outcome, _) =
        raw_ws_connect_outcome(token_port, "Cookie: nats_token=wrong\r\n", &connect).await;
    assert_eq!(outcome, "Authorization Violation");
    token_server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_no_auth_user_timeout_and_auth_validation() {
    let mut config = ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        http_port: -1,
        ..ServerConfig::default()
    };
    config
        .apply_config_text(
            r#"
            authorization { users: [ { user: "alice", password: "secret" } ] }
            websocket {
                host: "127.0.0.1"
                port: -1
                no_tls: true
                no_auth_user: "alice"
            }
            "#,
        )
        .unwrap();
    let server = Server::start(config).await.unwrap();
    let ws_port = server.websocket_addr().unwrap().port();
    let tcp_error = async_nats::ConnectOptions::new()
        .connect(format!("nats://127.0.0.1:{}", server.addr().port()))
        .await
        .expect_err("WS no_auth_user override must not affect TCP");
    assert_eq!(format!("{:?}", tcp_error.kind()), "AuthorizationViolation");
    let ws_client = async_nats::ConnectOptions::new()
        .connect(format!("ws://127.0.0.1:{ws_port}"))
        .await
        .expect("WS no_auth_user authenticates without credentials");
    let connz = http_json(server.monitor_addr().unwrap().port(), "/connz?auth=1").await;
    assert_eq!(
        connz["connections"][0]["authorized_user"].as_str(),
        Some("alice")
    );
    ws_client.flush().await.unwrap();
    drop(ws_client);
    server.shutdown().await;

    let mut timeout_config = websocket_server(true, false);
    {
        let websocket = timeout_config.websocket.as_mut().unwrap();
        websocket.username = Some("wsuser".to_owned());
        websocket.password = Some("wspw".to_owned());
        websocket.auth_timeout = Some(Duration::from_millis(50));
    }
    let timeout_server = Server::start(timeout_config).await.unwrap();
    let timeout_port = timeout_server.websocket_addr().unwrap().port();
    let (mut stream, info) = raw_ws_ready(timeout_port, "").await;
    assert!(info.contains("\"auth_required\":true"));
    let error = tokio::time::timeout(
        Duration::from_secs(2),
        read_server_bytes_until(&mut stream, b"Authentication Timeout"),
    )
    .await
    .expect("WS auth timeout fires promptly");
    assert!(
        error
            .windows(b"Authentication Timeout".len())
            .any(|window| window == b"Authentication Timeout")
    );
    drop(stream);
    timeout_server.shutdown().await;

    let mut with_user = websocket_server(true, false);
    with_user
        .apply_config_text("authorization { users: [ { user: \"alice\", password: \"secret\" } ] }")
        .unwrap();
    with_user.websocket.as_mut().unwrap().username = Some("wsuser".into());
    let error = Server::start(with_user).await.err().unwrap();
    assert_eq!(
        error.to_string(),
        "websocket authentication username not compatible with presence of users/nkeys"
    );

    let mut with_token = websocket_server(true, false);
    with_token
        .apply_config_text("authorization { users: [ { user: \"alice\", password: \"secret\" } ] }")
        .unwrap();
    with_token.websocket.as_mut().unwrap().token = Some("wstoken".into());
    let error = Server::start(with_token).await.err().unwrap();
    assert_eq!(
        error.to_string(),
        "websocket authentication token not compatible with presence of users/nkeys"
    );

    let mut ghost = websocket_server(true, false);
    ghost
        .apply_config_text("authorization { users: [ { user: \"alice\", password: \"secret\" } ] }")
        .unwrap();
    ghost.websocket.as_mut().unwrap().no_auth_user = Some("ghost".into());
    let error = Server::start(ghost).await.err().unwrap();
    assert!(
        error
            .to_string()
            .contains("no_auth_user: \"ghost\" not present as user or nkey")
    );

    let mut jwt_cookie = websocket_server(true, false);
    jwt_cookie.websocket.as_mut().unwrap().jwt_cookie = Some("nats_jwt".into());
    let error = Server::start(jwt_cookie).await.err().unwrap();
    assert!(
        error
            .to_string()
            .contains("trusted operators or trusted keys configuration is required")
    );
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

async fn handshake_first_connect_event(
    name: &str,
    url: String,
    root: Option<&Path>,
    tls_first: bool,
) -> Value {
    let mut options = async_nats::ConnectOptions::new();
    if let Some(root) = root {
        options = options.add_root_certificates(root.to_path_buf());
    }
    if tls_first {
        options = options.tls_first();
    }
    match options.connect(url).await {
        Ok(client) => {
            let info = client.server_info();
            client.flush().await.expect("handshake_first client flush");
            json!({
                "event": name,
                "outcome": "ok",
                "tls_required": info.tls_required,
                "tls_available": info.tls_available,
            })
        }
        Err(error) => json!({
            "event": name,
            "outcome": format!("{:?}", error.kind()),
        }),
    }
}

async fn handshake_first_fallback_scenario(
    tcp_port: u16,
    server_cert: &Path,
    wrong_cert: &Path,
) -> Vec<Value> {
    vec![
        handshake_first_connect_event(
            "tls_first",
            format!("tls://localhost:{tcp_port}"),
            Some(server_cert),
            true,
        )
        .await,
        handshake_first_connect_event(
            "legacy_tls_after_fallback",
            format!("tls://localhost:{tcp_port}"),
            Some(server_cert),
            false,
        )
        .await,
        handshake_first_connect_event(
            "plaintext_after_fallback",
            format!("nats://localhost:{tcp_port}"),
            None,
            false,
        )
        .await,
        handshake_first_connect_event(
            "tls_first_wrong_ca",
            format!("tls://localhost:{tcp_port}"),
            Some(wrong_cert),
            true,
        )
        .await,
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handshake_first_fallback_matches_reference_nats_server() {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "handshake-first-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&directory).unwrap();
    let (server_cert, server_key) = write_self_signed_server_cert(&directory, "server");
    let (wrong_cert, _wrong_key) = write_self_signed_server_cert(&directory, "wrong");
    let config_path = |path: &Path| path.to_string_lossy().replace('\\', "/");
    let server_cert_text = config_path(&server_cert);
    let server_key_text = config_path(&server_key);
    let config_template = |client_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {client_port}
allow_non_tls: true
tls {{
  cert_file: "{server_cert_text}"
  key_file: "{server_key_text}"
  handshake_first: auto
}}
"#
        )
    };
    let reference_client_port = free_port();
    let candidate_client_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_client_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate handshake_first server");
    let candidate_events =
        handshake_first_fallback_scenario(candidate.addr().port(), &server_cert, &wrong_cert).await;
    assert_eq!(candidate_events[0]["outcome"], "ok");
    assert_eq!(candidate_events[0]["tls_required"], true);
    assert_eq!(candidate_events[0]["tls_available"], true);
    assert_eq!(candidate_events[1]["outcome"], "ok");
    assert_eq!(candidate_events[1]["tls_required"], false);
    assert_eq!(candidate_events[1]["tls_available"], true);
    assert_eq!(candidate_events[2]["outcome"], "ok");
    assert_eq!(candidate_events[2]["tls_required"], false);
    assert_eq!(candidate_events[2]["tls_available"], true);
    assert_ne!(candidate_events[3]["outcome"], "ok");

    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping handshake_first reference diff");
        candidate.shutdown().await;
        let _ = std::fs::remove_dir_all(&directory);
        return;
    };
    let reference = PathBuf::from(reference);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );
    let reference_config_path = directory.join("reference.conf");
    std::fs::write(
        &reference_config_path,
        config_template(reference_client_port),
    )
    .unwrap();
    let child = Command::new(&reference)
        .arg("-c")
        .arg(&reference_config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn reference nats-server");
    let mut reference_server = ReferenceServer { child, directory };
    wait_for_port(reference_client_port, Some(&mut reference_server.child)).await;
    let reference_events =
        handshake_first_fallback_scenario(reference_client_port, &server_cert, &wrong_cert).await;
    assert_eq!(
        candidate_events, reference_events,
        "candidate handshake_first fallback behavior differs from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}

async fn allow_responses_service(
    port: u16,
    user: &str,
    password: &str,
    subject: &'static str,
) -> (
    async_nats::Client,
    mpsc::UnboundedReceiver<async_nats::Event>,
    async_nats::Subscriber,
) {
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    let options = async_nats::ConnectOptions::new()
        .user_and_password(user.to_owned(), password.to_owned())
        .event_callback(move |event| {
            let event_tx = event_tx.clone();
            async move {
                let _ = event_tx.send(event);
            }
        });
    let client = options
        .connect(format!("nats://127.0.0.1:{port}"))
        .await
        .expect("official async-nats service connects");
    let subscription = client.subscribe(subject).await.expect("service SUB");
    let _sentinel = client
        .subscribe("notallowed-sentinel")
        .await
        .expect("service denied sentinel SUB");
    client.flush().await.expect("service flush");
    (client, event_rx, subscription)
}

async fn next_publish_permission_violation(
    events: &mut mpsc::UnboundedReceiver<async_nats::Event>,
    wait: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return false;
        }
        match tokio::time::timeout(remaining, events.recv()).await {
            Ok(Some(async_nats::Event::ServerError(error))) => {
                if error
                    .to_string()
                    .contains("Permissions Violation for Publish to")
                {
                    return true;
                }
            }
            Ok(Some(_)) => {}
            Ok(None) | Err(_) => return false,
        }
    }
}

async fn allow_responses_scenario(port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    let requester = async_nats::ConnectOptions::new()
        .user_and_password("client".into(), "clientpw".into())
        .request_timeout(Some(Duration::from_millis(2_000)))
        .connect(format!("nats://127.0.0.1:{port}"))
        .await
        .expect("official async-nats requester connects");
    let mut allowed_subscription = requester
        .subscribe("allowed")
        .await
        .expect("requester SUB allowed");
    requester.flush().await.expect("requester flush");

    let (svc, mut svc_events, mut svc_sub) =
        allow_responses_service(port, "svc", "svcpw", "svc").await;
    // The denied sentinel SUB is sent after the service SUB; consuming its
    // violation proves the service subscription is registered.
    let _ = next_subscription_violation(&mut svc_events, Duration::from_secs(5)).await;
    {
        let requester_clone = requester.clone();
        let request =
            tokio::spawn(async move { requester_clone.request("svc", "ping".into()).await });
        let message = tokio::time::timeout(Duration::from_secs(5), svc_sub.next())
            .await
            .expect("svc receives request")
            .expect("svc subscription");
        let reply = message.reply.clone().expect("request reply subject");
        svc.publish(reply.clone(), "first".into()).await.unwrap();
        svc.flush().await.unwrap();
        let response = request.await.unwrap().expect("first response allowed");
        events.push(json!({
            "event": "default_first_response",
            "payload": String::from_utf8_lossy(&response.payload),
        }));
        svc.publish(reply, "second".into()).await.unwrap();
        svc.flush().await.unwrap();
        events.push(json!({
            "event": "default_second_response",
            "permission_violation": next_publish_permission_violation(
                &mut svc_events,
                Duration::from_secs(5)
            )
            .await,
        }));
        svc.publish("forbidden", "no".into()).await.unwrap();
        svc.flush().await.unwrap();
        events.push(json!({
            "event": "default_ordinary_publish",
            "permission_violation": next_publish_permission_violation(
                &mut svc_events,
                Duration::from_secs(5)
            )
            .await,
        }));
    }

    let (limited, mut limited_events, mut limited_sub) =
        allow_responses_service(port, "limited", "limitedpw", "svc3").await;
    let _ = next_subscription_violation(&mut limited_events, Duration::from_secs(5)).await;
    {
        // Subscribe to a fixed reply inbox before issuing the request. Using
        // async-nats' one-shot request inbox and subscribing after the first
        // response raced the second response under loaded CI runners.
        let reply = "_INBOX.s60.max_two";
        let mut observe = requester
            .subscribe(reply)
            .await
            .expect("requester SUB fixed reply inbox");
        requester.flush().await.expect("requester flush");
        requester
            .publish_with_reply("svc3", reply, "ping".into())
            .await
            .unwrap();
        requester.flush().await.unwrap();
        let message = tokio::time::timeout(Duration::from_secs(5), limited_sub.next())
            .await
            .expect("limited receives request")
            .expect("limited subscription");
        assert_eq!(message.reply.as_deref(), Some(reply));
        limited.publish(reply, "first".into()).await.unwrap();
        limited.flush().await.unwrap();
        let response = tokio::time::timeout(Duration::from_secs(5), observe.next())
            .await
            .expect("max_two first response timeout")
            .expect("max_two first response delivered");
        events.push(json!({
            "event": "max_two_first_response",
            "payload": String::from_utf8_lossy(&response.payload),
        }));
        limited.publish(reply, "second".into()).await.unwrap();
        limited.flush().await.unwrap();
        let second = tokio::time::timeout(Duration::from_secs(5), observe.next()).await;
        events.push(json!({
            "event": "max_two_second_response",
            "delivered": second.is_ok(),
            "payload": second.ok().flatten().map(|message| String::from_utf8_lossy(&message.payload).to_string()),
        }));
        limited.publish(reply, "third".into()).await.unwrap();
        limited.flush().await.unwrap();
        events.push(json!({
            "event": "max_two_third_response",
            "permission_violation": next_publish_permission_violation(
                &mut limited_events,
                Duration::from_secs(5)
            )
            .await,
        }));
    }

    let (expiring, mut expiring_events, mut expiring_sub) =
        allow_responses_service(port, "expiring", "expiringpw", "svc2").await;
    let _ = next_subscription_violation(&mut expiring_events, Duration::from_secs(5)).await;
    {
        let requester_clone = requester.clone();
        let request =
            tokio::spawn(async move { requester_clone.request("svc2", "ping".into()).await });
        let message = tokio::time::timeout(Duration::from_secs(5), expiring_sub.next())
            .await
            .expect("expiring receives request")
            .expect("expiring subscription");
        let reply = message.reply.clone().expect("request reply subject");
        tokio::time::sleep(Duration::from_millis(500)).await;
        expiring.publish(reply, "late".into()).await.unwrap();
        expiring.flush().await.unwrap();
        events.push(json!({
            "event": "ttl_expired_response",
            "permission_violation": next_publish_permission_violation(
                &mut expiring_events,
                Duration::from_secs(5)
            )
            .await,
        }));
        let outcome = request.await.unwrap();
        events.push(json!({
            "event": "ttl_expired_request",
            "outcome": if outcome.is_ok() { "ok" } else { "error" },
        }));
    }

    let (combo, mut combo_events, mut combo_sub) =
        allow_responses_service(port, "combo", "combopw", "svc4").await;
    let _ = next_subscription_violation(&mut combo_events, Duration::from_secs(5)).await;
    {
        combo.publish("allowed", "ok".into()).await.unwrap();
        combo.flush().await.unwrap();
        let allowed =
            tokio::time::timeout(Duration::from_secs(5), allowed_subscription.next()).await;
        events.push(json!({
            "event": "combo_explicit_publish_allowed",
            "delivered": allowed.is_ok(),
            "payload": allowed.ok().flatten().map(|message| String::from_utf8_lossy(&message.payload).to_string()),
        }));
        combo.publish("denied.topic", "no".into()).await.unwrap();
        combo.flush().await.unwrap();
        events.push(json!({
            "event": "combo_explicit_publish_denied",
            "permission_violation": next_publish_permission_violation(
                &mut combo_events,
                Duration::from_secs(5)
            )
            .await,
        }));
        let requester_clone = requester.clone();
        let request =
            tokio::spawn(async move { requester_clone.request("svc4", "ping".into()).await });
        let message = tokio::time::timeout(Duration::from_secs(5), combo_sub.next())
            .await
            .expect("combo receives request")
            .expect("combo subscription");
        let reply = message.reply.clone().expect("request reply subject");
        combo.publish(reply, "pong".into()).await.unwrap();
        combo.flush().await.unwrap();
        let response = request.await.unwrap().expect("combo response allowed");
        events.push(json!({
            "event": "combo_response",
            "payload": String::from_utf8_lossy(&response.payload),
        }));
    }
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn allow_responses_permissions_match_reference_nats_server() {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "allow-responses-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = |client_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {client_port}

authorization {{
  users: [
    {{ user: "client", password: "clientpw" }}
    {{ user: "svc", password: "svcpw", permissions: {{
        publish: {{ deny: ">" }}
        subscribe: {{ allow: ["svc"] }}
        allow_responses: true
    }} }}
    {{ user: "limited", password: "limitedpw", permissions: {{
        publish: {{ deny: ">" }}
        subscribe: {{ allow: ["svc3"] }}
        allow_responses: {{ max: 2, expires: "30s" }}
    }} }}
    {{ user: "expiring", password: "expiringpw", permissions: {{
        publish: {{ deny: ">" }}
        subscribe: {{ allow: ["svc2"] }}
        allow_responses: {{ max: 5, expires: "300ms" }}
    }} }}
    {{ user: "combo", password: "combopw", permissions: {{
        publish: {{ allow: ["allowed"] }}
        subscribe: {{ allow: ["svc4"] }}
        allow_responses: {{ max: 1, expires: "30s" }}
    }} }}
  ]
}}
"#
        )
    };
    let reference_client_port = free_port();
    let candidate_client_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_client_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate allow_responses server");
    let candidate_events = allow_responses_scenario(candidate.addr().port()).await;
    assert_eq!(candidate_events[0]["payload"], "first");
    assert_eq!(candidate_events[1]["permission_violation"], true);
    assert_eq!(candidate_events[2]["permission_violation"], true);
    assert_eq!(candidate_events[3]["payload"], "first");
    assert_eq!(candidate_events[4]["delivered"], true);
    assert_eq!(candidate_events[4]["payload"], "second");
    assert_eq!(candidate_events[5]["permission_violation"], true);
    assert_eq!(candidate_events[6]["permission_violation"], true);
    assert_eq!(candidate_events[7]["outcome"], "error");
    assert_eq!(candidate_events[8]["delivered"], true);
    assert_eq!(candidate_events[8]["payload"], "ok");
    assert_eq!(candidate_events[9]["permission_violation"], true);
    assert_eq!(candidate_events[10]["payload"], "pong");

    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping allow_responses reference diff");
        candidate.shutdown().await;
        let _ = std::fs::remove_dir_all(&directory);
        return;
    };
    let reference = PathBuf::from(reference);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );
    let reference_config_path = directory.join("reference.conf");
    std::fs::write(
        &reference_config_path,
        config_template(reference_client_port),
    )
    .unwrap();
    let child = Command::new(&reference)
        .arg("-c")
        .arg(&reference_config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn reference nats-server");
    let mut reference_server = ReferenceServer { child, directory };
    wait_for_port(reference_client_port, Some(&mut reference_server.child)).await;
    let reference_events = allow_responses_scenario(reference_client_port).await;
    assert_eq!(
        candidate_events, reference_events,
        "candidate allow_responses behavior differs from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}

async fn connect_capture_events(
    port: u16,
    user: &str,
    password: &str,
) -> (
    async_nats::Client,
    mpsc::UnboundedReceiver<async_nats::Event>,
) {
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    let options = async_nats::ConnectOptions::new()
        .user_and_password(user.to_owned(), password.to_owned())
        .event_callback(move |event| {
            let event_tx = event_tx.clone();
            async move {
                let _ = event_tx.send(event);
            }
        });
    let client = options
        .connect(format!("nats://127.0.0.1:{port}"))
        .await
        .expect("official async-nats client connects");
    (client, event_rx)
}

async fn next_subscription_violation(
    events: &mut mpsc::UnboundedReceiver<async_nats::Event>,
    wait: Duration,
) -> Option<String> {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return None;
        }
        match tokio::time::timeout(remaining, events.recv()).await {
            Ok(Some(async_nats::Event::ServerError(error))) => {
                let message = error.to_string();
                if message.contains("Permissions Violation for Subscription to") {
                    return Some(message);
                }
            }
            Ok(Some(_)) => {}
            Ok(None) | Err(_) => return None,
        }
    }
}

async fn queue_permission_scenario(port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    let requester = async_nats::ConnectOptions::new()
        .user_and_password("requester".into(), "requesterpw".into())
        .connect(format!("nats://127.0.0.1:{port}"))
        .await
        .expect("official async-nats requester connects");

    let (workers, mut workers_events) = connect_capture_events(port, "workers", "workerspw").await;
    let mut workers_eu = workers
        .queue_subscribe("svc", "workers.eu".to_owned())
        .await
        .expect("workers queue SUB");
    workers.flush().await.expect("workers flush");
    let mut workers_other = workers
        .queue_subscribe("svc", "other".to_owned())
        .await
        .expect("workers other queue SUB");
    let mut workers_plain = workers.subscribe("svc").await.expect("workers plain SUB");
    workers.flush().await.expect("workers flush");
    events.push(json!({
        "event": "workers_other_violation",
        "violation": next_subscription_violation(&mut workers_events, Duration::from_secs(2)).await,
    }));
    events.push(json!({
        "event": "workers_plain_violation",
        "violation": next_subscription_violation(&mut workers_events, Duration::from_secs(2)).await,
    }));
    requester.publish("svc", "hello".into()).await.unwrap();
    requester.flush().await.unwrap();
    let workers_eu_delivery = tokio::time::timeout(Duration::from_secs(2), workers_eu.next()).await;
    events.push(json!({
        "event": "workers_eu_delivery",
        "delivered": workers_eu_delivery.is_ok(),
        "payload": workers_eu_delivery.ok().flatten().map(|message| String::from_utf8_lossy(&message.payload).to_string()),
    }));
    let workers_other_delivery =
        tokio::time::timeout(Duration::from_millis(200), workers_other.next()).await;
    events.push(json!({
        "event": "workers_other_delivery",
        "delivered": workers_other_delivery.is_ok(),
    }));
    let workers_plain_delivery =
        tokio::time::timeout(Duration::from_millis(200), workers_plain.next()).await;
    events.push(json!({
        "event": "workers_plain_delivery",
        "delivered": workers_plain_delivery.is_ok(),
    }));

    let (qdeny, mut qdeny_events) = connect_capture_events(port, "qdeny", "qdenypw").await;
    let mut qdeny_good = qdeny
        .queue_subscribe("svc", "good".to_owned())
        .await
        .expect("qdeny good queue SUB");
    let mut qdeny_bad = qdeny
        .queue_subscribe("svc", "bad".to_owned())
        .await
        .expect("qdeny bad literal queue SUB");
    let mut qdeny_bad_eu = qdeny
        .queue_subscribe("svc", "bad.eu".to_owned())
        .await
        .expect("qdeny bad.eu queue SUB");
    let mut qdeny_plain = qdeny.subscribe("svc").await.expect("qdeny plain SUB");
    let _qdeny_sentinel = qdeny
        .queue_subscribe("svc", "bad.sentinel".to_owned())
        .await
        .expect("qdeny sentinel queue SUB");
    qdeny.flush().await.expect("qdeny flush");
    events.push(json!({
        "event": "qdeny_bad_eu_violation",
        "violation": next_subscription_violation(&mut qdeny_events, Duration::from_secs(2)).await,
    }));
    // The sentinel SUB is sent after the plain SUB. Waiting for its violation
    // proves the server processed the plain SUB before we publish.
    let _ = next_subscription_violation(&mut qdeny_events, Duration::from_secs(2)).await;
    requester.publish("svc", "hello".into()).await.unwrap();
    requester.flush().await.unwrap();
    let qdeny_good_delivery = tokio::time::timeout(Duration::from_secs(2), qdeny_good.next()).await;
    events.push(json!({
        "event": "qdeny_good_delivery",
        "delivered": qdeny_good_delivery.is_ok(),
    }));
    let qdeny_bad_delivery = tokio::time::timeout(Duration::from_secs(2), qdeny_bad.next()).await;
    events.push(json!({
        "event": "qdeny_bad_literal_delivery",
        "delivered": qdeny_bad_delivery.is_ok(),
    }));
    let qdeny_plain_delivery =
        tokio::time::timeout(Duration::from_secs(2), qdeny_plain.next()).await;
    events.push(json!({
        "event": "qdeny_plain_delivery",
        "delivered": qdeny_plain_delivery.is_ok(),
    }));
    let qdeny_bad_eu_delivery =
        tokio::time::timeout(Duration::from_millis(200), qdeny_bad_eu.next()).await;
    events.push(json!({
        "event": "qdeny_bad_eu_delivery",
        "delivered": qdeny_bad_eu_delivery.is_ok(),
    }));

    let (delivery, mut delivery_events) =
        connect_capture_events(port, "delivery", "deliverypw").await;
    let mut delivery_workers = delivery
        .queue_subscribe("svc.>", "workers.eu".to_owned())
        .await
        .expect("delivery workers queue SUB");
    let mut delivery_other = delivery
        .queue_subscribe("svc.>", "other".to_owned())
        .await
        .expect("delivery other queue SUB");
    let mut delivery_plain = delivery
        .subscribe("svc.>")
        .await
        .expect("delivery plain SUB");
    let _delivery_sentinel = delivery
        .subscribe("notallowed")
        .await
        .expect("delivery denied sentinel SUB");
    delivery.flush().await.expect("delivery flush");
    // The denied sentinel SUB is sent after all allowed SUBs; its violation
    // proves the server registered them before we publish.
    let _ = next_subscription_violation(&mut delivery_events, Duration::from_secs(2)).await;
    requester
        .publish("svc.public", "public".into())
        .await
        .unwrap();
    requester.flush().await.unwrap();
    let public_workers =
        tokio::time::timeout(Duration::from_secs(2), delivery_workers.next()).await;
    events.push(json!({
        "event": "delivery_public_workers",
        "delivered": public_workers.is_ok(),
        "payload": public_workers.ok().flatten().map(|message| String::from_utf8_lossy(&message.payload).to_string()),
    }));
    let public_other = tokio::time::timeout(Duration::from_secs(2), delivery_other.next()).await;
    events.push(json!({
        "event": "delivery_public_other",
        "delivered": public_other.is_ok(),
        "payload": public_other.ok().flatten().map(|message| String::from_utf8_lossy(&message.payload).to_string()),
    }));
    let public_plain = tokio::time::timeout(Duration::from_secs(2), delivery_plain.next()).await;
    events.push(json!({
        "event": "delivery_public_plain",
        "delivered": public_plain.is_ok(),
        "payload": public_plain.ok().flatten().map(|message| String::from_utf8_lossy(&message.payload).to_string()),
    }));
    requester
        .publish("svc.secret", "secret".into())
        .await
        .unwrap();
    requester.flush().await.unwrap();
    let secret_workers =
        tokio::time::timeout(Duration::from_millis(300), delivery_workers.next()).await;
    events.push(json!({
        "event": "delivery_secret_workers",
        "delivered": secret_workers.is_ok(),
    }));
    let secret_other = tokio::time::timeout(Duration::from_secs(2), delivery_other.next()).await;
    events.push(json!({
        "event": "delivery_secret_other",
        "delivered": secret_other.is_ok(),
        "payload": secret_other.ok().flatten().map(|message| String::from_utf8_lossy(&message.payload).to_string()),
    }));
    let secret_plain = tokio::time::timeout(Duration::from_secs(2), delivery_plain.next()).await;
    events.push(json!({
        "event": "delivery_secret_plain",
        "delivered": secret_plain.is_ok(),
        "payload": secret_plain.ok().flatten().map(|message| String::from_utf8_lossy(&message.payload).to_string()),
    }));
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_qualified_permissions_match_reference_nats_server() {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "queue-permissions-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = |client_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {client_port}

authorization {{
  users: [
    {{ user: "requester", password: "requesterpw" }}
    {{ user: "workers", password: "workerspw", permissions: {{ subscribe: {{ allow: ["svc workers.*"] }} }} }}
    {{ user: "qdeny", password: "qdenypw", permissions: {{ subscribe: {{ allow: [">"], deny: ["svc bad.*"] }} }} }}
    {{ user: "delivery", password: "deliverypw", permissions: {{ subscribe: {{ allow: ["svc.>"], deny: ["svc.secret workers.*"] }} }} }}
  ]
}}
"#
        )
    };
    let reference_client_port = free_port();
    let candidate_client_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_client_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate queue permission server");
    let candidate_events = queue_permission_scenario(candidate.addr().port()).await;
    assert_eq!(
        candidate_events[0]["violation"],
        "nats: Permissions Violation for Subscription to \"svc\" using queue \"other\""
    );
    assert_eq!(
        candidate_events[1]["violation"],
        "nats: Permissions Violation for Subscription to \"svc\""
    );
    assert_eq!(candidate_events[2]["delivered"], true);
    assert_eq!(candidate_events[2]["payload"], "hello");
    assert_eq!(candidate_events[3]["delivered"], false);
    assert_eq!(candidate_events[4]["delivered"], false);
    assert_eq!(
        candidate_events[5]["violation"],
        "nats: Permissions Violation for Subscription to \"svc\" using queue \"bad.eu\""
    );
    assert_eq!(candidate_events[6]["delivered"], true);
    assert_eq!(candidate_events[7]["delivered"], true);
    assert_eq!(candidate_events[8]["delivered"], true);
    assert_eq!(candidate_events[9]["delivered"], false);
    assert_eq!(candidate_events[10]["delivered"], true);
    assert_eq!(candidate_events[10]["payload"], "public");
    assert_eq!(candidate_events[11]["delivered"], true);
    assert_eq!(candidate_events[11]["payload"], "public");
    assert_eq!(candidate_events[12]["delivered"], true);
    assert_eq!(candidate_events[12]["payload"], "public");
    assert_eq!(candidate_events[13]["delivered"], false);
    assert_eq!(candidate_events[14]["delivered"], true);
    assert_eq!(candidate_events[14]["payload"], "secret");
    assert_eq!(candidate_events[15]["delivered"], true);
    assert_eq!(candidate_events[15]["payload"], "secret");

    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping queue permissions reference diff");
        candidate.shutdown().await;
        let _ = std::fs::remove_dir_all(&directory);
        return;
    };
    let reference = PathBuf::from(reference);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );
    let reference_config_path = directory.join("reference.conf");
    std::fs::write(
        &reference_config_path,
        config_template(reference_client_port),
    )
    .unwrap();
    let child = Command::new(&reference)
        .arg("-c")
        .arg(&reference_config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn reference nats-server");
    let mut reference_server = ReferenceServer { child, directory };
    wait_for_port(reference_client_port, Some(&mut reference_server.child)).await;
    let reference_events = queue_permission_scenario(reference_client_port).await;
    assert_eq!(
        candidate_events, reference_events,
        "candidate queue-qualified permissions differ from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}

fn tls_client_config_with_versions(
    root: &Path,
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> rustls::ClientConfig {
    let mut roots = rustls::RootCertStore::empty();
    let mut reader = std::io::BufReader::new(std::fs::File::open(root).unwrap());
    for certificate in rustls_pemfile::certs(&mut reader) {
        roots.add(certificate.unwrap()).unwrap();
    }
    #[allow(deprecated)]
    let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
    rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .expect("client protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth()
}

async fn tls_min_version_event(name: &str, url: String, root: &Path) -> Value {
    let options = async_nats::ConnectOptions::new().add_root_certificates(root.to_path_buf());
    match options.connect(url).await {
        Ok(client) => {
            let info = client.server_info();
            client.flush().await.expect("tls min_version client flush");
            json!({
                "event": name,
                "outcome": "ok",
                "tls_required": info.tls_required,
            })
        }
        Err(error) => json!({
            "event": name,
            "outcome": format!("{:?}", error.kind()),
        }),
    }
}

/// Direct rustls probe limited to one TLS protocol version. async-nats 0.53
/// has no public min/max version option for its own connector; its
/// `tls_client_config` path also eagerly loads platform roots, which is not
/// usable in every native Windows account. The official client still performs
/// the NATS connection event while this probe isolates the TLS version.
async fn tls_version_probe(
    port: u16,
    root: &Path,
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> bool {
    let config = std::sync::Arc::new(tls_client_config_with_versions(root, versions));
    let probe = async {
        let mut stream = tokio::net::TcpStream::connect(("localhost", port))
            .await
            .ok()?;
        // NATS sends its plaintext INFO before the TLS upgrade on this path.
        let mut info = Vec::new();
        loop {
            let mut byte = [0u8; 1];
            if stream.read(&mut byte).await.ok()? == 0 {
                return None;
            }
            info.push(byte[0]);
            if info.ends_with(b"\r\n") {
                break;
            }
            if info.len() > 65_536 {
                return None;
            }
        }
        let server_name = rustls::pki_types::ServerName::try_from("localhost")
            .ok()?
            .to_owned();
        let connector = tokio_rustls::TlsConnector::from(config);
        connector.connect(server_name, stream).await.ok()?;
        Some(())
    };
    matches!(
        tokio::time::timeout(Duration::from_secs(3), probe).await,
        Ok(Some(()))
    )
}

async fn tls_min_version_scenario(port: u16, server_cert: &Path, case_name: &str) -> Vec<Value> {
    let url = format!("tls://localhost:{port}");
    vec![
        tls_min_version_event(&format!("{case_name}_nats_client"), url, server_cert).await,
        json!({
            "event": format!("{case_name}_tls12_probe"),
            "handshake_ok": tls_version_probe(port, server_cert, &[&rustls::version::TLS12]).await,
        }),
        json!({
            "event": format!("{case_name}_tls13_probe"),
            "handshake_ok": tls_version_probe(port, server_cert, &[&rustls::version::TLS13]).await,
        }),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_min_version_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "tls-min-version-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let cases = [
        ("min13", "  min_version: \"1.3\"\n", false),
        ("min12", "  min_version: \"1.2\"\n", true),
        ("default_versions", "", true),
    ];
    let mut candidate_events = Vec::new();
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    for (case_name, min_version_line, tls12_allowed) in cases {
        let directory = root.join(case_name);
        std::fs::create_dir_all(&directory).unwrap();
        let (server_cert, server_key) = write_self_signed_server_cert(&directory, "server");
        let config_path = |path: &Path| path.to_string_lossy().replace('\\', "/");
        let server_cert_text = config_path(&server_cert);
        let server_key_text = config_path(&server_key);
        let config_template = |port: u16| {
            format!(
                r#"host: "127.0.0.1"
port: {port}
tls {{
  cert_file: "{server_cert_text}"
  key_file: "{server_key_text}"
{min_version_line}}}
"#
            )
        };
        let candidate_port = free_port();
        let reference_port = free_port();
        let candidate_config_path = directory.join("candidate.conf");
        std::fs::write(&candidate_config_path, config_template(candidate_port)).unwrap();
        let mut candidate_config = ServerConfig::default();
        candidate_config
            .load_config_file(&candidate_config_path)
            .unwrap();
        let candidate = Server::start(candidate_config)
            .await
            .expect("start candidate min_version server");
        let events =
            tls_min_version_scenario(candidate.addr().port(), &server_cert, case_name).await;
        assert_eq!(
            events[0]["outcome"], "ok",
            "case {case_name} official async-nats client"
        );
        assert_eq!(
            events[1]["handshake_ok"], tls12_allowed,
            "case {case_name} TLS 1.2 probe"
        );
        assert_eq!(
            events[2]["handshake_ok"], true,
            "case {case_name} TLS 1.3 probe"
        );
        candidate_events.extend(events);
        candidate.shutdown().await;

        if let Some(reference) = reference.as_ref() {
            let reference_path = PathBuf::from(reference.as_os_str());
            assert!(
                reference_path.is_file(),
                "missing reference binary {reference_path:?}"
            );
            let reference_config_path = directory.join("reference.conf");
            std::fs::write(&reference_config_path, config_template(reference_port)).unwrap();
            let child = Command::new(&reference_path)
                .arg("-c")
                .arg(&reference_config_path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn reference nats-server");
            let mut reference_server = ReferenceServer {
                child,
                directory: directory.clone(),
            };
            wait_for_port(reference_port, Some(&mut reference_server.child)).await;
            let events = tls_min_version_scenario(reference_port, &server_cert, case_name).await;
            reference_events.extend(events);
            reference_servers.push(reference_server);
        }
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate tls.min_version behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping tls.min_version reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

fn closed_connz_record_view(connection: &Value) -> Value {
    json!({
        "cid": connection["cid"],
        "kind": connection["kind"],
        "type": connection["type"],
        "ip": connection["ip"],
        "name": connection.get("name").cloned().unwrap_or(Value::Null),
        "lang": connection.get("lang").cloned().unwrap_or(Value::Null),
        "version": connection.get("version").cloned().unwrap_or(Value::Null),
        "reason": connection.get("reason").cloned().unwrap_or(Value::Null),
        "stop_present": connection.get("stop").is_some(),
        "authorized_user": connection
            .get("authorized_user")
            .cloned()
            .unwrap_or(Value::Null),
        "subscriptions": connection["subscriptions"],
        "subscriptions_list": connection
            .get("subscriptions_list")
            .cloned()
            .unwrap_or(Value::Null),
        "in_msgs": connection["in_msgs"],
        "out_msgs": connection["out_msgs"],
        "in_bytes": connection["in_bytes"],
        "out_bytes": connection["out_bytes"],
    })
}

fn closed_connz_view(payload: &Value) -> Value {
    let connections = payload["connections"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    json!({
        "num_connections": payload["num_connections"],
        "total": payload["total"],
        "offset": payload["offset"],
        "limit": payload["limit"],
        "connections": connections
            .iter()
            .map(closed_connz_record_view)
            .collect::<Vec<_>>(),
    })
}

async fn wait_closed_connz_total(monitor_port: u16, total: u64) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let value = http_json(monitor_port, "/connz?state=closed&subs=1&auth=1").await;
        if value["total"].as_u64() == Some(total) {
            return value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "closed connz total did not reach {total}: {value}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_connz_names_and_total(
    monitor_port: u16,
    path: &str,
    required_names: &[&str],
    total: u64,
) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let value = http_json(monitor_port, path).await;
        let names: Vec<&str> = value["connections"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|connection| connection["name"].as_str())
            .collect();
        let all_present = required_names.iter().all(|name| names.contains(name));
        if value["total"].as_u64() == Some(total) && all_present {
            return value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "connz {path} did not reach total {total} with {required_names:?}: {value}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn closed_connz_connect(port: u16, name: &str) -> async_nats::Client {
    async_nats::ConnectOptions::new()
        .name(name)
        .user_and_password("s65".into(), "s65pw".into())
        .connect(format!("nats://127.0.0.1:{port}"))
        .await
        .expect("official async-nats auth client connects")
}

async fn closed_connz_subscribe_and_receive(
    client: &async_nats::Client,
    subject: &str,
) -> async_nats::Subscriber {
    let mut subscription = client.subscribe(subject.to_owned()).await.unwrap();
    client
        .publish(subject.to_owned(), "warmup".into())
        .await
        .unwrap();
    client.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), subscription.next())
        .await
        .expect("closed connz warmup timeout")
        .expect("closed connz warmup message");
    assert_eq!(message.payload.as_ref(), b"warmup");
    subscription
}

async fn closed_connz_raw_ring2(port: u16, subject: &str) -> TcpStream {
    let (mut stream, _) = raw_tcp_ready(port).await;
    let connect = "CONNECT {\"verbose\":false,\"pedantic\":false,\"name\":\"s65-ring-2\",\"lang\":\"rust\",\"version\":\"0.53.0\",\"protocol\":1,\"echo\":true,\"headers\":true,\"no_responders\":true,\"user\":\"s65\",\"pass\":\"s65pw\"}\r\n";
    stream
        .write_all(
            format!("{connect}SUB {subject} 1\r\nPUB {subject} 6\r\nwarmup\r\nPING\r\n").as_bytes(),
        )
        .await
        .unwrap();
    let received = tokio::time::timeout(
        Duration::from_secs(3),
        read_plain_bytes_until(&mut stream, b"PONG\r\n"),
    )
    .await
    .expect("S65 raw warmup timeout");
    assert!(
        received
            .windows(b"MSG s65.ring.two 1 6\r\nwarmup\r\n".len())
            .any(|window| window == b"MSG s65.ring.two 1 6\r\nwarmup\r\n"),
        "S65 raw client did not receive its warmup message: {received:?}"
    );
    // Half-close the write side (clean FIN), then read until the server closes
    // its half. This avoids Windows turning a drop with pending receive data
    // into RST, which would make the recorded reason nondeterministically
    // "Read Error" instead of the client-initiated "Client Closed".
    stream.shutdown().await.expect("S65 raw client half-close");
    loop {
        let mut drained = [0u8; 64];
        let read = tokio::time::timeout(Duration::from_secs(3), stream.read(&mut drained))
            .await
            .expect("S65 raw client EOF timeout")
            .expect("S65 raw client read after half-close");
        if read == 0 {
            break;
        }
    }
    stream
}

async fn closed_connz_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    // One raw TCP connect/close mirrors the readiness probe the reference
    // process needs, consuming the same first external cid on both servers.
    let dummy = loop {
        match TcpStream::connect((Ipv4Addr::LOCALHOST, tcp_port)).await {
            Ok(stream) => break stream,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    drop(dummy);
    wait_closed_connz_total(monitor_port, 1).await;

    let ring1 = closed_connz_connect(tcp_port, "s65-ring-1").await;
    drop(ring1);
    wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&subs=1&auth=1",
        &["s65-ring-1"],
        2,
    )
    .await;

    // A raw connection avoids async-nats Subscriber::drop enqueueing UNSUB
    // before the connection closes. Closing this TCP stream without UNSUB
    // deterministically preserves the active subscription in the closed record.
    let ring2 = closed_connz_raw_ring2(tcp_port, "s65.ring.two").await;
    drop(ring2);
    wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&subs=1&auth=1",
        &["s65-ring-1", "s65-ring-2"],
        2,
    )
    .await;

    let ring3 = closed_connz_connect(tcp_port, "s65-ring-3").await;
    drop(ring3);
    let closed_ring = wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&subs=1&auth=1",
        &["s65-ring-2", "s65-ring-3"],
        2,
    )
    .await;
    events.push(json!({
        "event": "closed_ring",
        "connz": closed_connz_view(&closed_ring),
    }));

    let ring3_cid = closed_ring["connections"]
        .as_array()
        .unwrap()
        .iter()
        .find(|connection| connection["name"] == "s65-ring-3")
        .expect("ring3 record")["cid"]
        .as_u64()
        .expect("ring3 cid");
    let cid_filter = http_json(
        monitor_port,
        &format!("/connz?state=closed&cid={ring3_cid}&limit=100&subs=1&auth=1"),
    )
    .await;
    events.push(json!({
        "event": "closed_cid_filter",
        "connz": closed_connz_view(&cid_filter),
    }));

    let unknown_cid = http_json(
        monitor_port,
        &format!(
            "/connz?state=closed&cid={}&limit=100&subs=1&auth=1",
            ring3_cid + 1000
        ),
    )
    .await;
    events.push(json!({
        "event": "closed_unknown_cid",
        "connz": closed_connz_view(&unknown_cid),
    }));

    let closed_page = http_json(
        monitor_port,
        "/connz?state=closed&offset=1&limit=1&subs=1&auth=1",
    )
    .await;
    events.push(json!({
        "event": "closed_pagination",
        "connz": closed_connz_view(&closed_page),
    }));

    let open = closed_connz_connect(tcp_port, "s65-open").await;
    let open_subscription = closed_connz_subscribe_and_receive(&open, "s65.open").await;
    let any_state = wait_connz_names_and_total(
        monitor_port,
        "/connz?state=any&subs=1&auth=1",
        &["s65-ring-2", "s65-ring-3", "s65-open"],
        3,
    )
    .await;
    events.push(json!({
        "event": "closed_and_open_any",
        "connz": closed_connz_view(&any_state),
    }));

    let bad_auth = async_nats::ConnectOptions::new()
        .name("s65-bad")
        .user_and_password("s65".into(), "wrong-password".into())
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await;
    assert!(bad_auth.is_err(), "wrong credentials must not connect");
    let auth_failure = wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&subs=1&auth=1",
        &["s65-ring-3", "s65-bad"],
        2,
    )
    .await;
    events.push(json!({
        "event": "auth_failure_closed",
        "connz": closed_connz_view(&auth_failure),
    }));

    let all_alias = wait_connz_names_and_total(
        monitor_port,
        "/connz?state=all&subs=1&auth=1",
        &["s65-ring-3", "s65-open", "s65-bad"],
        3,
    )
    .await;
    events.push(json!({
        "event": "state_all_alias",
        "connz": closed_connz_view(&all_alias),
    }));

    let response = raw_http(
        monitor_port,
        "GET /connz?state=bogus HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
    )
    .await;
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("");
    let body = if head
        .to_ascii_lowercase()
        .contains("\r\ntransfer-encoding: chunked")
    {
        String::from_utf8(decode_chunked_body(body.as_bytes())).unwrap()
    } else {
        body.to_owned()
    };
    events.push(json!({
        "event": "invalid_state",
        "status": status,
        "body": body,
    }));

    drop(open);
    drop(open_subscription);
    events
}

async fn maxconn_closed_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    let dummy = loop {
        match TcpStream::connect((Ipv4Addr::LOCALHOST, tcp_port)).await {
            Ok(stream) => break stream,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    drop(dummy);
    wait_closed_connz_total(monitor_port, 1).await;

    let open = closed_connz_connect(tcp_port, "s65-maxconn-open").await;
    let rejected = async_nats::ConnectOptions::new()
        .name("s65-maxconn-b")
        .user_and_password("s65".into(), "s65pw".into())
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await;
    assert!(
        rejected.is_err(),
        "max_connections must reject the second client"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let closed = loop {
        let value = http_json(monitor_port, "/connz?state=closed&subs=1&auth=1").await;
        if value["total"].as_u64() == Some(1)
            && value["connections"][0]["reason"] == "Maximum Connections Exceeded"
        {
            break value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "max_connections rejection was not recorded: {value}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    events.push(json!({
        "event": "max_connections_rejected",
        "connz": closed_connz_view(&closed),
    }));
    drop(open);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_client_ring_and_connz_state_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("closed-connz-differential-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();

    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
max_closed_clients: 2
authorization {{ users: [ {{ user: "s65", password: "s65pw" }} ] }}
"#
        )
    };
    let maxconn_config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
max_connections: 1
max_closed_clients: 1
authorization {{ users: [ {{ user: "s65", password: "s65pw" }} ] }}
"#
        )
    };
    let directory = root.join("closed_connz");
    std::fs::create_dir_all(&directory).unwrap();
    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate closed connz server");
    let mut candidate_events = closed_connz_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let maxconn_directory = root.join("maxconn");
    std::fs::create_dir_all(&maxconn_directory).unwrap();
    let candidate_maxconn_tcp_port = free_port();
    let candidate_maxconn_monitor_port = free_port();
    let candidate_maxconn_config_path = maxconn_directory.join("candidate.conf");
    std::fs::write(
        &candidate_maxconn_config_path,
        maxconn_config_template(candidate_maxconn_tcp_port, candidate_maxconn_monitor_port),
    )
    .unwrap();
    let mut candidate_maxconn_config = ServerConfig::default();
    candidate_maxconn_config
        .load_config_file(&candidate_maxconn_config_path)
        .unwrap();
    let candidate_maxconn = Server::start(candidate_maxconn_config)
        .await
        .expect("start candidate maxconn closed connz server");
    candidate_events.extend(
        maxconn_closed_scenario(
            candidate_maxconn.addr().port(),
            candidate_maxconn.monitor_addr().unwrap().port(),
        )
        .await,
    );
    candidate_maxconn.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events
            .extend(closed_connz_scenario(reference_tcp_port, reference_monitor_port).await);
        reference_servers.push(reference_server);

        let maxconn_reference_tcp_port = free_port();
        let maxconn_reference_monitor_port = free_port();
        let maxconn_reference_config_path = maxconn_directory.join("reference.conf");
        std::fs::write(
            &maxconn_reference_config_path,
            maxconn_config_template(maxconn_reference_tcp_port, maxconn_reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&maxconn_reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for max_connections");
        let mut reference_server = ReferenceServer {
            child,
            directory: maxconn_directory.clone(),
        };
        wait_for_port(
            maxconn_reference_monitor_port,
            Some(&mut reference_server.child),
        )
        .await;
        reference_events.extend(
            maxconn_closed_scenario(maxconn_reference_tcp_port, maxconn_reference_monitor_port)
                .await,
        );
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate closed-client connz behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping closed-client connz reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

fn connz_s66_record_view(connection: &Value, include_detail: bool) -> Value {
    let mut value = json!({
        "cid": connection["cid"],
        "name": connection.get("name").cloned().unwrap_or(Value::Null),
        "authorized_user": connection
            .get("authorized_user")
            .cloned()
            .unwrap_or(Value::Null),
        "reason": connection.get("reason").cloned().unwrap_or(Value::Null),
        "stop_present": connection.get("stop").is_some(),
        "subscriptions": connection["subscriptions"],
        "in_msgs": connection["in_msgs"],
        "out_msgs": connection["out_msgs"],
        "in_bytes": connection["in_bytes"],
        "out_bytes": connection["out_bytes"],
        "subscriptions_list_present": connection.get("subscriptions_list").is_some(),
        "subscriptions_list_detail_present": connection
            .get("subscriptions_list_detail")
            .is_some(),
    });
    if include_detail {
        let details = connection
            .get("subscriptions_list_detail")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut normalized: Vec<Value> = details
            .iter()
            .map(|detail| {
                json!({
                    "subject": detail["subject"],
                    "qgroup": detail.get("qgroup").cloned().unwrap_or(Value::Null),
                    "sid": detail["sid"],
                    "msgs": detail["msgs"],
                    "max": detail.get("max").cloned().unwrap_or(Value::Null),
                    "cid": detail["cid"],
                })
            })
            .collect();
        normalized.sort_by(|left, right| {
            left["subject"]
                .as_str()
                .unwrap_or("")
                .cmp(right["subject"].as_str().unwrap_or(""))
        });
        value["subscriptions_list_detail"] = Value::Array(normalized);
    }
    value
}

fn connz_s66_page_view(payload: &Value, include_detail: bool) -> Value {
    let connections = payload["connections"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    json!({
        "num_connections": payload["num_connections"],
        "total": payload["total"],
        "offset": payload["offset"],
        "limit": payload["limit"],
        "connections": connections
            .iter()
            .map(|connection| connz_s66_record_view(connection, include_detail))
            .collect::<Vec<_>>(),
    })
}

async fn connz_s66_error(monitor_port: u16, path: &str) -> Value {
    let response = raw_http(
        monitor_port,
        &format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"),
    )
    .await;
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("");
    let body = if head
        .to_ascii_lowercase()
        .contains("\r\ntransfer-encoding: chunked")
    {
        String::from_utf8(decode_chunked_body(body.as_bytes())).unwrap()
    } else {
        body.to_owned()
    };
    json!({
        "status": status,
        "body": body,
    })
}

async fn s66_connect(
    port: u16,
    user: &str,
    name: &str,
) -> (
    async_nats::Client,
    mpsc::UnboundedReceiver<async_nats::Event>,
) {
    let (event_tx, event_rx) = mpsc::unbounded_channel();
    let client = async_nats::ConnectOptions::new()
        .name(name)
        .user_and_password(user.to_owned(), "s66pw".to_owned())
        .event_callback(move |event| {
            let event_tx = event_tx.clone();
            async move {
                let _ = event_tx.send(event);
            }
        })
        .connect(format!("nats://127.0.0.1:{port}"))
        .await
        .expect("official async-nats S66 client connects");
    (client, event_rx)
}

async fn s66_subscription_barrier(
    client: &async_nats::Client,
    events: &mut mpsc::UnboundedReceiver<async_nats::Event>,
) {
    let sentinel = client.subscribe("s66.deny").await.unwrap();
    client.flush().await.unwrap();
    let violation = next_subscription_violation(events, Duration::from_secs(2)).await;
    assert!(
        violation.is_some(),
        "denied sentinel SUB did not prove prior subscriptions were registered"
    );
    drop(sentinel);
}

async fn connz_sort_detail_filter_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    let dummy = loop {
        match TcpStream::connect((Ipv4Addr::LOCALHOST, tcp_port)).await {
            Ok(stream) => break stream,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    drop(dummy);
    wait_closed_connz_total(monitor_port, 1).await;

    let (carol, mut carol_events) = s66_connect(tcp_port, "carol", "s66-carol").await;
    let mut carol_main = carol.subscribe("s66.carol").await.unwrap();
    s66_subscription_barrier(&carol, &mut carol_events).await;

    let (bob, mut bob_events) = s66_connect(tcp_port, "bob", "s66-bob").await;
    let mut bob_main = bob.subscribe("s66.bob").await.unwrap();
    let mut bob_extra = bob.subscribe("s66.bob.extra").await.unwrap();
    bob_extra.unsubscribe_after(2).await.unwrap();
    s66_subscription_barrier(&bob, &mut bob_events).await;

    let (alice, mut alice_events) = s66_connect(tcp_port, "alice", "s66-alice").await;
    let mut alice_main = alice.subscribe("s66.alice").await.unwrap();
    let _alice_extra = alice.subscribe("s66.alice.extra").await.unwrap();
    let _alice_queue = alice
        .queue_subscribe("s66.queue", "workers".to_owned())
        .await
        .unwrap();
    s66_subscription_barrier(&alice, &mut alice_events).await;

    for _ in 0..3 {
        alice.publish("s66.bob", "12345".into()).await.unwrap();
    }
    alice.flush().await.unwrap();
    for _ in 0..2 {
        bob.publish("s66.carol", "12".into()).await.unwrap();
    }
    bob.flush().await.unwrap();
    carol.publish("s66.alice", "123".into()).await.unwrap();
    carol.flush().await.unwrap();

    for _ in 0..3 {
        tokio::time::timeout(Duration::from_secs(3), bob_main.next())
            .await
            .expect("bob delivery timeout")
            .expect("bob delivery");
    }
    for _ in 0..2 {
        tokio::time::timeout(Duration::from_secs(3), carol_main.next())
            .await
            .expect("carol delivery timeout")
            .expect("carol delivery");
    }
    tokio::time::timeout(Duration::from_secs(3), alice_main.next())
        .await
        .expect("alice delivery timeout")
        .expect("alice delivery");

    let sort_cid = http_json(monitor_port, "/connz?sort=cid&auth=1").await;
    events.push(json!({
        "event": "open_sort_cid",
        "connz": connz_s66_page_view(&sort_cid, false),
    }));
    let sort_msgs_from = http_json(monitor_port, "/connz?sort=msgs_from&auth=1").await;
    events.push(json!({
        "event": "open_sort_msgs_from",
        "connz": connz_s66_page_view(&sort_msgs_from, false),
    }));
    let sort_msgs_to = http_json(monitor_port, "/connz?sort=msgs_to&auth=1").await;
    events.push(json!({
        "event": "open_sort_msgs_to",
        "connz": connz_s66_page_view(&sort_msgs_to, false),
    }));
    let sort_bytes_from = http_json(monitor_port, "/connz?sort=bytes_from&auth=1").await;
    events.push(json!({
        "event": "open_sort_bytes_from",
        "connz": connz_s66_page_view(&sort_bytes_from, false),
    }));
    let sort_bytes_to = http_json(monitor_port, "/connz?sort=bytes_to&auth=1").await;
    events.push(json!({
        "event": "open_sort_bytes_to",
        "connz": connz_s66_page_view(&sort_bytes_to, false),
    }));
    let sort_subs = http_json(monitor_port, "/connz?sort=subs&auth=1").await;
    events.push(json!({
        "event": "open_sort_subs",
        "connz": connz_s66_page_view(&sort_subs, false),
    }));
    let sort_uptime = http_json(monitor_port, "/connz?sort=uptime&auth=1").await;
    events.push(json!({
        "event": "open_sort_uptime",
        "connz": connz_s66_page_view(&sort_uptime, false),
    }));
    let open_detail = http_json(monitor_port, "/connz?sort=cid&subs=detail&auth=1").await;
    events.push(json!({
        "event": "open_subs_detail",
        "connz": connz_s66_page_view(&open_detail, true),
    }));
    let user_filter = http_json(monitor_port, "/connz?user=alice&sort=cid&auth=1").await;
    events.push(json!({
        "event": "open_user_filter",
        "connz": connz_s66_page_view(&user_filter, false),
    }));
    let acc_filter = http_json(monitor_port, "/connz?acc=$G&sort=cid&auth=1").await;
    events.push(json!({
        "event": "open_acc_filter",
        "connz": connz_s66_page_view(&acc_filter, false),
    }));
    let acc_unknown = http_json(monitor_port, "/connz?acc=missing&sort=cid&auth=1").await;
    events.push(json!({
        "event": "open_acc_unknown",
        "connz": connz_s66_page_view(&acc_unknown, false),
    }));
    events.push(json!({
        "event": "invalid_sort",
        "response": connz_s66_error(monitor_port, "/connz?sort=nope").await,
    }));
    events.push(json!({
        "event": "sort_stop_on_open_error",
        "response": connz_s66_error(monitor_port, "/connz?sort=stop").await,
    }));

    drop(alice);
    drop(alice_main);
    drop(_alice_extra);
    drop(_alice_queue);
    wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&user=alice&auth=1",
        &["s66-alice"],
        1,
    )
    .await;
    let bad_auth = async_nats::ConnectOptions::new()
        .name("s66-bad")
        .user_and_password("alice".into(), "wrong-password".into())
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await;
    assert!(bad_auth.is_err(), "wrong credentials must not connect");
    wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&user=alice&auth=1",
        &["s66-alice", "s66-bad"],
        2,
    )
    .await;

    let closed_detail = http_json(
        monitor_port,
        "/connz?state=closed&user=alice&subs=detail&sort=cid&auth=1",
    )
    .await;
    events.push(json!({
        "event": "closed_user_subs_detail",
        "connz": connz_s66_page_view(&closed_detail, true),
    }));
    let closed_reason = http_json(
        monitor_port,
        "/connz?state=closed&user=alice&sort=reason&auth=1",
    )
    .await;
    events.push(json!({
        "event": "closed_sort_reason",
        "connz": connz_s66_page_view(&closed_reason, false),
    }));
    let closed_stop = http_json(
        monitor_port,
        "/connz?state=closed&user=alice&sort=stop&auth=1",
    )
    .await;
    events.push(json!({
        "event": "closed_sort_stop",
        "connz": connz_s66_page_view(&closed_stop, false),
    }));
    let closed_acc = http_json(monitor_port, "/connz?state=closed&acc=$G&auth=1").await;
    events.push(json!({
        "event": "closed_acc_filter",
        "connz": connz_s66_page_view(&closed_acc, false),
    }));

    drop(bob);
    drop(carol);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connz_sort_subscriptions_detail_and_filters_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("connz-sort-differential-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("connz_sort");
    std::fs::create_dir_all(&directory).unwrap();

    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
max_closed_clients: 2
authorization {{
  users: [
    {{ user: "carol", password: "s66pw", permissions: {{ subscribe: {{ deny: ["s66.deny"] }} }} }}
    {{ user: "bob", password: "s66pw", permissions: {{ subscribe: {{ deny: ["s66.deny"] }} }} }}
    {{ user: "alice", password: "s66pw", permissions: {{ subscribe: {{ deny: ["s66.deny"] }} }} }}
  ]
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S66 server");
    let candidate_events = connz_sort_detail_filter_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events =
            connz_sort_detail_filter_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate connz sort/detail/filter behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping connz sort/detail reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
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
        websocket: Some(WebsocketConfig {
            host: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: -1,
            no_tls: false,
            compression: false,
            handshake_timeout: Duration::from_secs(2),
            tls: Some(TlsConfig {
                cert_file: cert_path.clone(),
                key_file: key_path,
                ca_file: None,
                verify_client: false,
                verify_optional: false,
                pinned_certs: Vec::new(),
                map: false,
                handshake_first: false,
                handshake_first_fallback: Duration::ZERO,
                min_version: None,
                cipher_suites: None,
                allow_insecure_cipher_suites: false,
                timeout: Duration::from_secs(2),
            }),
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
    let info = client.server_info();
    assert_eq!(info.host, "127.0.0.1");
    assert_eq!(info.port, port);
    assert!(info.tls_required);
    assert!(info.tls_available);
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

async fn websocket_auth_scenario(
    client_port: u16,
    websocket_port: u16,
    monitor_port: u16,
) -> Vec<Value> {
    let mut events = Vec::new();
    let connect = json!({"verbose": false, "pedantic": false, "protocol": 1, "headers": true});

    let tcp = async_nats::ConnectOptions::new()
        .user_and_password("global".into(), "globalpw".into())
        .connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("TCP global credentials");
    let mut tcp_sub = tcp.subscribe("auth.tcp").await.unwrap();
    tcp.flush().await.unwrap();
    tcp.publish("auth.tcp", "tcp-ok".into()).await.unwrap();
    tcp.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), tcp_sub.next())
        .await
        .unwrap()
        .expect("tcp auth message");
    let connz = http_json(monitor_port, "/connz?auth=1").await;
    let tcp_auth = connz["connections"]
        .as_array()
        .and_then(|connections| {
            connections
                .iter()
                .find_map(|connection| connection["authorized_user"].as_str())
        })
        .map(str::to_owned);
    events.push(json!({
        "event": "tcp_global",
        "payload": String::from_utf8_lossy(&message.payload),
        "authorized_user": tcp_auth,
    }));
    tcp.flush().await.unwrap();
    drop(tcp);

    let error = async_nats::ConnectOptions::new()
        .user_and_password("wsuser".into(), "wspw".into())
        .connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect_err("WS-only user must not authenticate TCP");
    events.push(json!({
        "event": "tcp_with_ws_credentials",
        "error": format!("{:?}", error.kind()),
    }));

    for (label, options) in [
        ("ws_missing_credentials", async_nats::ConnectOptions::new()),
        (
            "ws_global_credentials",
            async_nats::ConnectOptions::new().user_and_password("global".into(), "globalpw".into()),
        ),
    ] {
        let error = options
            .connect(format!("ws://127.0.0.1:{websocket_port}"))
            .await
            .expect_err("WS override rejects missing/global credentials");
        events.push(json!({
            "event": label,
            "error": format!("{:?}", error.kind()),
        }));
    }

    let ws_client = async_nats::ConnectOptions::new()
        .user_and_password("wsuser".into(), "wspw".into())
        .connect(format!("ws://127.0.0.1:{websocket_port}"))
        .await
        .expect("WS override credentials");
    let mut ws_sub = ws_client.subscribe("auth.ws").await.unwrap();
    ws_client.flush().await.unwrap();
    ws_client.publish("auth.ws", "ws-ok".into()).await.unwrap();
    ws_client.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), ws_sub.next())
        .await
        .unwrap()
        .expect("ws auth message");
    let connz = http_json(monitor_port, "/connz?auth=1").await;
    let ws_auth = connz["connections"]
        .as_array()
        .and_then(|connections| {
            connections
                .iter()
                .find_map(|connection| connection["authorized_user"].as_str())
        })
        .map(str::to_owned);
    events.push(json!({
        "event": "ws_override_credentials",
        "payload": String::from_utf8_lossy(&message.payload),
        "authorized_user": ws_auth,
    }));
    ws_client.flush().await.unwrap();
    drop(ws_client);

    let (mut cookie_stream, cookie_info) = raw_ws_ready(
        websocket_port,
        "Cookie: nats_user=wsuser; nats_pass=wspw\r\n",
    )
    .await;
    send_frame(
        &mut cookie_stream,
        true,
        0x2,
        None,
        format!("CONNECT {connect}\r\nPING\r\n").as_bytes(),
    )
    .await;
    let cookie_received = read_server_bytes_until(&mut cookie_stream, b"PONG\r\n").await;
    let connz = http_json(monitor_port, "/connz?auth=1").await;
    let cookie_auth = connz["connections"]
        .as_array()
        .and_then(|connections| {
            connections
                .iter()
                .find_map(|connection| connection["authorized_user"].as_str())
        })
        .map(str::to_owned);
    events.push(json!({
        "event": "cookie_credentials",
        "pong": cookie_received.windows(4).any(|window| window == b"PONG"),
        "authorized_user": cookie_auth,
        "info_auth_required": cookie_info.contains("\"auth_required\":true"),
    }));
    drop(cookie_stream);

    let (outcome, _) = raw_ws_connect_outcome(
        websocket_port,
        "Cookie: nats_user=wsuser; nats_pass=wrong\r\n",
        &connect,
    )
    .await;
    events.push(json!({"event": "wrong_cookie", "outcome": outcome}));
    let explicit = json!({
        "verbose": false, "pedantic": false, "protocol": 1, "headers": true,
        "user": "wsuser", "pass": "wspw"
    });
    let (outcome, _) = raw_ws_connect_outcome(
        websocket_port,
        "Cookie: nats_user=evil; nats_pass=wrong\r\n",
        &explicit,
    )
    .await;
    events.push(json!({"event": "explicit_credentials_override_cookie", "outcome": outcome}));
    let explicit_wrong = json!({
        "verbose": false, "pedantic": false, "protocol": 1, "headers": true,
        "user": "wrong", "pass": "wrong"
    });
    let (outcome, _) = raw_ws_connect_outcome(
        websocket_port,
        "Cookie: nats_user=wsuser; nats_pass=wspw\r\n",
        &explicit_wrong,
    )
    .await;
    events.push(json!({"event": "explicit_wrong_credentials_override_cookie", "outcome": outcome}));
    let (outcome, _) = raw_ws_connect_outcome(websocket_port, "", &connect).await;
    events.push(json!({"event": "no_cookie_no_credentials", "outcome": outcome}));

    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_auth_override_and_cookies_match_reference_nats_server() {
    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping WS auth reference diff");
        return;
    };
    let reference = PathBuf::from(reference);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );

    let reference_client_port = free_port();
    let reference_websocket_port = free_port();
    let reference_monitor_port = free_port();
    let candidate_client_port = free_port();
    let candidate_websocket_port = free_port();
    let candidate_monitor_port = free_port();
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "websocket-auth-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&directory).unwrap();
    let config_path = directory.join("reference.conf");
    let reference_config = format!(
        r#"host: "127.0.0.1"
port: {reference_client_port}
http_port: {reference_monitor_port}
authorization {{
  user: "global"
  password: "globalpw"
}}
websocket {{
  host: "127.0.0.1"
  port: {reference_websocket_port}
  no_tls: true
  authorization {{
    user: "wsuser"
    password: "wspw"
  }}
  user_cookie: "nats_user"
  pass_cookie: "nats_pass"
}}
"#
    );
    std::fs::write(&config_path, &reference_config).unwrap();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        format!(
            r#"host: "127.0.0.1"
port: {candidate_client_port}
http_port: {candidate_monitor_port}
authorization {{
  user: "global"
  password: "globalpw"
}}
websocket {{
  host: "127.0.0.1"
  port: {candidate_websocket_port}
  no_tls: true
  authorization {{
    user: "wsuser"
    password: "wspw"
  }}
  user_cookie: "nats_user"
  pass_cookie: "nats_pass"
}}
"#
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
    wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate");
    wait_for_port(candidate_monitor_port, None).await;

    let reference_events = websocket_auth_scenario(
        reference_client_port,
        reference_websocket_port,
        reference_monitor_port,
    )
    .await;
    let candidate_events = websocket_auth_scenario(
        candidate.addr().port(),
        candidate.websocket_addr().unwrap().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    assert_eq!(
        candidate_events, reference_events,
        "candidate WS auth override/cookie behavior differs from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_compression_negotiates_only_when_offered_and_supported() {
    let (server, port) = start_websocket_with(|websocket| websocket.compression = true).await;
    let offer = "Sec-WebSocket-Extensions: permessage-deflate; client_no_context_takeover\r\nNats-No-Masking: true\r\n";
    let (mut stream, head) = raw_websocket(port, offer).await;
    assert!(head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"));
    assert!(head.contains(
        "Sec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; client_no_context_takeover\r\n"
    ));
    let (info, info_frames) =
        read_decoded_server_until(&mut stream, b"\"version\":\"2.15.4\"").await;
    assert!(
        info.windows(b"\"version\":\"2.15.4\"".len())
            .any(|window| window == b"\"version\":\"2.15.4\"")
    );
    assert!(info_frames.iter().any(|compressed| *compressed));

    let connect = json!({"verbose": false, "pedantic": false, "protocol": 1, "headers": true});
    send_compressed_message(
        &mut stream,
        format!("CONNECT {connect}\r\nPING\r\n").as_bytes(),
        false,
    )
    .await;
    let (pong, _pong_frames) = read_decoded_server_until(&mut stream, b"PONG\r\n").await;
    assert!(pong.windows(4).any(|window| window == b"PONG"));
    send_compressed_message(&mut stream, b"PING\r\n", true).await;
    let (pong, pong_frames) = read_decoded_server_until(&mut stream, b"PONG\r\n").await;
    assert!(pong.windows(4).any(|window| window == b"PONG"));
    assert_eq!(pong_frames.last(), Some(&false));
    drop(stream);

    let (mut stream, head) = raw_websocket(port, "Nats-No-Masking: true\r\n").await;
    assert!(!head.contains("Sec-WebSocket-Extensions:"));
    let (_, frames) = read_decoded_server_until(&mut stream, b"\"version\":\"2.15.4\"").await;
    assert!(frames.iter().all(|compressed| !*compressed));
    drop(stream);
    assert_eq!(official_websocket_roundtrip(port).await, "ok");
    server.shutdown().await;

    let (server, port) = start_websocket_with(|websocket| websocket.compression = false).await;
    let (mut stream, head) = raw_websocket(port, offer).await;
    assert!(head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"));
    assert!(!head.contains("Sec-WebSocket-Extensions:"));
    let (_, frames) = read_decoded_server_until(&mut stream, b"\"version\":\"2.15.4\"").await;
    assert!(frames.iter().all(|compressed| !*compressed));
    send_compressed_message(&mut stream, b"PING\r\n", false).await;
    let (_, rsv1, opcode, payload) = read_frame_full(&mut stream).await;
    assert!(!rsv1);
    assert_eq!(opcode, 0x8);
    assert_eq!(&payload[..2], &1002u16.to_be_bytes());
    drop(stream);
    server.shutdown().await;
}

fn response_extension(head: &str) -> Option<String> {
    head.split("\r\n").find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("sec-websocket-extensions")
            .then(|| value.trim().to_owned())
    })
}

async fn websocket_compression_scenario(port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    let offer = "Sec-WebSocket-Extensions: permessage-deflate\r\nNats-No-Masking: true\r\n";
    let (mut stream, head) = raw_websocket(port, offer).await;
    let (info, info_frames) =
        read_decoded_server_until(&mut stream, b"\"version\":\"2.15.4\"").await;
    events.push(json!({
        "event": "negotiated_info",
        "extension": response_extension(&head),
        "info_has_version": info.windows(b"\"version\":\"2.15.4\"".len())
            .any(|window| window == b"\"version\":\"2.15.4\""),
        "info_frames": info_frames,
    }));
    let connect = json!({"verbose": false, "pedantic": false, "protocol": 1, "headers": true});
    send_compressed_message(
        &mut stream,
        format!("CONNECT {connect}\r\nPING\r\n").as_bytes(),
        false,
    )
    .await;
    let (pong, pong_frames) = read_decoded_server_until(&mut stream, b"PONG\r\n").await;
    events.push(json!({
        "event": "compressed_connect_and_ping",
        "pong": pong.windows(4).any(|window| window == b"PONG"),
        "frames": pong_frames,
    }));
    send_compressed_message(&mut stream, b"PING\r\n", true).await;
    let (pong, pong_frames) = read_decoded_server_until(&mut stream, b"PONG\r\n").await;
    events.push(json!({
        "event": "fragmented_compressed_ping",
        "pong": pong.windows(4).any(|window| window == b"PONG"),
        "frames": pong_frames,
    }));
    drop(stream);

    let (mut plain, plain_head) = raw_websocket(port, "Nats-No-Masking: true\r\n").await;
    let (_, plain_frames) = read_decoded_server_until(&mut plain, b"\"version\":\"2.15.4\"").await;
    events.push(json!({
        "event": "no_offer",
        "extension": response_extension(&plain_head),
        "frames": plain_frames,
    }));
    drop(plain);
    events.push(json!({
        "event": "official_async_nats_no_offer_roundtrip",
        "payload": official_websocket_roundtrip(port).await,
    }));
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_compression_matches_reference_nats_server() {
    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping compression reference diff");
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
        .join(format!("websocket-compression-diff-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let config_path = directory.join("reference.conf");
    std::fs::write(
        &config_path,
        format!(
            "host: \"127.0.0.1\"\nport: {reference_client_port}\nwebsocket {{\n  host: \"127.0.0.1\"\n  port: {reference_websocket_port}\n  no_tls: true\n  compression: true\n}}\n"
        ),
    )
    .unwrap();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        format!(
            "host: \"127.0.0.1\"\nport: {candidate_client_port}\nwebsocket {{\n  host: \"127.0.0.1\"\n  port: {candidate_websocket_port}\n  no_tls: true\n  compression: true\n}}\n"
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
        .expect("start candidate compression server");
    let candidate_websocket_port = candidate.websocket_addr().unwrap().port();

    let reference_events = websocket_compression_scenario(reference_websocket_port).await;
    let candidate_events = websocket_compression_scenario(candidate_websocket_port).await;
    assert_eq!(
        candidate_events, reference_events,
        "candidate compression behavior differs from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}

async fn websocket_ping_monitor_scenario(
    tcp_port: u16,
    websocket_port: u16,
    monitor_port: u16,
) -> Vec<Value> {
    let connect = json!({"verbose": false, "pedantic": false, "protocol": 1, "headers": true});
    let mut events = Vec::new();

    let (mut websocket, _info) = raw_ws_ready(websocket_port, "").await;
    send_frame(
        &mut websocket,
        true,
        0x2,
        None,
        format!("CONNECT {connect}\r\nPING\r\n").as_bytes(),
    )
    .await;
    let pong = read_server_bytes_until(&mut websocket, b"PONG\r\n").await;
    let mut pings = pong
        .windows(b"PING\r\n".len())
        .filter(|candidate| *candidate == b"PING\r\n")
        .count();
    if pings > 0 {
        send_frame(&mut websocket, true, 0x2, None, b"PONG\r\n").await;
    }
    pings += count_ws_pings_for_window(&mut websocket, Duration::from_millis(1000)).await;

    let varz = http_json(monitor_port, "/varz").await;
    let connz = http_json(monitor_port, "/connz").await;
    let connections = connz["connections"].as_array().cloned().unwrap_or_default();
    let websocket_port_matches =
        varz["websocket"]["port"].as_u64() == Some(u64::from(websocket_port));
    let mut websocket_varz = varz["websocket"].clone();
    if let Some(object) = websocket_varz.as_object_mut() {
        object.insert(
            "port".to_owned(),
            Value::String("<bound_websocket_port>".to_owned()),
        );
    }
    events.push(json!({
        "event": "ws_ping_override",
        "pong": pong.windows(4).any(|window| window == b"PONG"),
        "pings_at_least_two": pings >= 2,
    }));
    events.push(json!({
        "event": "monitor_projection",
        "global_ping_interval": varz["ping_interval"],
        "websocket": websocket_varz,
        "websocket_port_matches": websocket_port_matches,
        "connz_ws_client_visible": connections
            .iter()
            .any(|connection| connection["kind"] == "Client"),
        "connz_ws_type": connections
            .iter()
            .find(|connection| connection["kind"] == "Client")
            .and_then(|connection| connection["type"].as_str()),
        "connz_websocket_field_present": connections
            .iter()
            .any(|connection| connection.get("websocket").is_some()),
    }));
    drop(websocket);

    let (mut tcp, _tcp_info) = raw_tcp_ready(tcp_port).await;
    tcp.write_all(format!("CONNECT {connect}\r\nPING\r\n").as_bytes())
        .await
        .unwrap();
    let tcp_pong = tokio::time::timeout(
        Duration::from_secs(3),
        read_plain_bytes_until(&mut tcp, b"PONG\r\n"),
    )
    .await
    .expect("TCP PONG timeout");
    let tcp_ping = tokio::time::timeout(
        Duration::from_millis(700),
        read_plain_bytes_until(&mut tcp, b"PING\r\n"),
    )
    .await
    .is_ok();
    events.push(json!({
        "event": "tcp_global_ping",
        "pong": tcp_pong.windows(4).any(|window| window == b"PONG"),
        "ping_within_700ms": tcp_ping,
    }));

    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_ping_interval_overrides_only_websocket_and_varz_projects_options() {
    let config = ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        http_port: -1,
        ping_interval: Duration::from_secs(60),
        websocket: Some(WebsocketConfig {
            host: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: -1,
            no_tls: true,
            compression: true,
            handshake_timeout: Duration::from_secs(6),
            ping_interval: Duration::from_millis(200),
            same_origin: true,
            allowed_origins: vec!["http://allowed.example".to_owned()],
            auth_timeout: Some(Duration::from_secs(3)),
            ..WebsocketConfig::default()
        }),
        ..ServerConfig::default()
    };
    let server = Server::start(config)
        .await
        .expect("start WebSocket ping/monitor server");
    let websocket_port = server.websocket_addr().unwrap().port();
    let monitor = server.monitor_addr().unwrap().port();

    let varz = http_json(monitor, "/varz").await;
    assert_eq!(varz["ping_interval"], 60_000_000_000u64);
    assert_eq!(
        varz["websocket"],
        json!({
            "host": "127.0.0.1",
            "port": websocket_port,
            "handshake_timeout": 6_000_000_000u64,
            "auth_timeout": 3,
            "no_tls": true,
            "same_origin": true,
            "allowed_origins": ["http://allowed.example"],
            "compression": true,
        })
    );
    assert!(varz["websocket"].get("ping_interval").is_none());

    let events =
        websocket_ping_monitor_scenario(server.addr().port(), websocket_port, monitor).await;
    assert_eq!(events[0]["pong"], true);
    assert_eq!(events[0]["pings_at_least_two"], true);
    assert_eq!(events[1]["connz_ws_client_visible"], true);
    assert_eq!(events[1]["connz_ws_type"], "websocket");
    assert_eq!(events[1]["connz_websocket_field_present"], false);
    assert_eq!(events[2]["pong"], true);
    assert_eq!(events[2]["ping_within_700ms"], false);

    // The official async-nats WebSocket client must keep responding to the
    // shortened NATS PING cadence for multiple intervals.
    let client = async_nats::ConnectOptions::new()
        .connect(format!("ws://127.0.0.1:{websocket_port}"))
        .await
        .expect("official async-nats WebSocket client connects");
    let mut subscription = client.subscribe("s52.ping").await.unwrap();
    client.flush().await.unwrap();
    tokio::time::sleep(Duration::from_millis(1200)).await;
    client.publish("s52.ping", "alive".into()).await.unwrap();
    client.flush().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), subscription.next())
        .await
        .unwrap()
        .expect("message delivered after multiple WebSocket ping intervals");
    assert_eq!(message.payload.as_ref(), b"alive");
    client.flush().await.unwrap();
    drop(client);

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_ping_interval_and_varz_monitor_match_reference_nats_server() {
    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping WS ping/monitor reference diff");
        return;
    };
    let reference = PathBuf::from(reference);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );

    let reference_client_port = free_port();
    let reference_websocket_port = free_port();
    let reference_monitor_port = free_port();
    let candidate_client_port = free_port();
    let candidate_websocket_port = free_port();
    let candidate_monitor_port = free_port();
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "websocket-ping-monitor-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = |client_port: u16, websocket_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {client_port}
http_port: {monitor_port}
ping_interval: "60s"
websocket {{
  host: "127.0.0.1"
  port: {websocket_port}
  no_tls: true
  compression: true
  handshake_timeout: "6s"
  same_origin: true
  allowed_origins: ["http://allowed.example"]
  ping_interval: "200ms"
  authorization {{
    timeout: 3
  }}
}}
"#
        )
    };
    let config_path = directory.join("reference.conf");
    std::fs::write(
        &config_path,
        config_template(
            reference_client_port,
            reference_websocket_port,
            reference_monitor_port,
        ),
    )
    .unwrap();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(
            candidate_client_port,
            candidate_websocket_port,
            candidate_monitor_port,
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
    wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate ping/monitor server");
    wait_for_port(candidate_monitor_port, None).await;

    let reference_events = websocket_ping_monitor_scenario(
        reference_client_port,
        reference_websocket_port,
        reference_monitor_port,
    )
    .await;
    let candidate_events = websocket_ping_monitor_scenario(
        candidate.addr().port(),
        candidate.websocket_addr().unwrap().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    assert_eq!(
        candidate_events, reference_events,
        "candidate WS ping/monitor behavior differs from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}

async fn connection_types_scenario(
    tcp_port: u16,
    websocket_port: u16,
    nkey_seed: &str,
) -> Vec<Value> {
    let mut events = Vec::new();
    for (user, password) in [
        ("both", "pw"),
        ("ws", "pw"),
        ("tcp", "pw"),
        ("mqtt", "pw"),
        ("mixed", "pw"),
    ] {
        for (transport, url) in [
            ("tcp", format!("nats://127.0.0.1:{tcp_port}")),
            ("ws", format!("ws://127.0.0.1:{websocket_port}")),
        ] {
            let options = async_nats::ConnectOptions::new()
                .user_and_password(user.to_owned(), password.to_owned());
            let outcome = match options.connect(url).await {
                Ok(client) => {
                    client.flush().await.expect("authorized client flush");
                    "ok".to_owned()
                }
                Err(error) => format!("{:?}", error.kind()),
            };
            events.push(json!({
                "case": user,
                "transport": transport,
                "outcome": outcome,
            }));
        }
    }
    for (transport, url) in [
        ("tcp", format!("nats://127.0.0.1:{tcp_port}")),
        ("ws", format!("ws://127.0.0.1:{websocket_port}")),
    ] {
        let outcome = match async_nats::ConnectOptions::with_nkey(nkey_seed.to_owned())
            .connect(url)
            .await
        {
            Ok(client) => {
                client.flush().await.expect("authorized nkey client flush");
                "ok".to_owned()
            }
            Err(error) => format!("{:?}", error.kind()),
        };
        events.push(json!({
            "case": "nkey",
            "transport": transport,
            "outcome": outcome,
        }));
    }
    for (transport, url) in [
        ("tcp", format!("nats://127.0.0.1:{tcp_port}")),
        ("ws", format!("ws://127.0.0.1:{websocket_port}")),
    ] {
        let outcome = match async_nats::ConnectOptions::new().connect(url).await {
            Ok(client) => {
                client
                    .flush()
                    .await
                    .expect("authorized no_auth_user client flush");
                "ok".to_owned()
            }
            Err(error) => format!("{:?}", error.kind()),
        };
        events.push(json!({
            "case": "anonymous",
            "transport": transport,
            "outcome": outcome,
        }));
    }
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn allowed_connection_types_restrict_transport_and_match_reference_nats_server() {
    let key_pair = NkeyKeyPair::new_user();
    let public_key = key_pair.public_key();
    let seed = key_pair.seed().unwrap();
    let reference_client_port = free_port();
    let reference_websocket_port = free_port();
    let candidate_client_port = free_port();
    let candidate_websocket_port = free_port();
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "allowed-connection-types-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = |client_port: u16, websocket_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {client_port}
no_auth_user: "tcp"
websocket {{
  host: "127.0.0.1"
  port: {websocket_port}
  no_tls: true
}}
authorization {{
  users: [
    {{ user: "both", password: "pw", allowed_connection_types: ["STANDARD", "WEBSOCKET"] }}
    {{ user: "ws", password: "pw", allowed_connection_types: "WEBSOCKET" }}
    {{ user: "tcp", password: "pw", connection_types: ["STANDARD"] }}
    {{ user: "mqtt", password: "pw", clients: ["MQTT"] }}
    {{ user: "mixed", password: "pw", allowed_connection_types: ["mqtt", "websocket"] }}
    {{ nkey: "{public_key}", allowed_connection_types: ["WEBSOCKET"] }}
  ]
}}
"#
        )
    };
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_client_port, candidate_websocket_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate allowed-connection-types server");
    let candidate_events = connection_types_scenario(
        candidate.addr().port(),
        candidate.websocket_addr().unwrap().port(),
        &seed,
    )
    .await;
    for event in &candidate_events {
        let case = event["case"].as_str().unwrap();
        let transport = event["transport"].as_str().unwrap();
        let expected_allowed = matches!(
            (case, transport),
            ("both", _)
                | ("ws", "ws")
                | ("tcp", "tcp")
                | ("mixed", "ws")
                | ("nkey", "ws")
                | ("anonymous", "tcp")
        );
        assert_eq!(
            event["outcome"] == "ok",
            expected_allowed,
            "unexpected candidate allowed_connection_types outcome: {event}"
        );
    }
    assert_eq!(candidate_events.len(), 14);

    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!(
            "NATS_RS_REFERENCE_BIN is not set; skipping allowed_connection_types reference diff"
        );
        candidate.shutdown().await;
        let _ = std::fs::remove_dir_all(&directory);
        return;
    };
    let reference = PathBuf::from(reference);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );
    let reference_config_path = directory.join("reference.conf");
    std::fs::write(
        &reference_config_path,
        config_template(reference_client_port, reference_websocket_port),
    )
    .unwrap();
    let child = Command::new(&reference)
        .arg("-c")
        .arg(&reference_config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn reference nats-server");
    let mut reference_server = ReferenceServer { child, directory };
    wait_for_port(reference_client_port, Some(&mut reference_server.child)).await;
    wait_for_port(reference_websocket_port, Some(&mut reference_server.child)).await;
    let reference_events =
        connection_types_scenario(reference_client_port, reference_websocket_port, &seed).await;
    assert_eq!(
        candidate_events, reference_events,
        "candidate allowed_connection_types behavior differs from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}

fn write_self_signed_server_cert(directory: &Path, prefix: &str) -> (PathBuf, PathBuf) {
    let cert_path = directory.join(format!("{prefix}.pem"));
    let key_path = directory.join(format!("{prefix}.key"));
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
    (cert_path, key_path)
}

async fn websocket_tls_connect_event(
    name: &str,
    url: String,
    root: PathBuf,
    tcp_port: u16,
    websocket_port: u16,
) -> Value {
    match async_nats::ConnectOptions::new()
        .add_root_certificates(root)
        .connect(url)
        .await
    {
        Ok(client) => {
            let info = client.server_info();
            client.flush().await.expect("TLS client flush");
            let expected_port = if name.starts_with("tcp") {
                tcp_port
            } else {
                websocket_port
            };
            let reported_port = if info.port == tcp_port {
                "tcp"
            } else if info.port == websocket_port {
                "websocket"
            } else {
                "unexpected"
            };
            json!({
                "event": name,
                "outcome": "ok",
                "host": info.host,
                "reported_port": reported_port,
                "port_matches": info.port == expected_port,
                "tls_required": info.tls_required,
                "tls_available": info.tls_available,
            })
        }
        Err(error) => json!({
            "event": name,
            "outcome": format!("{:?}", error.kind()),
        }),
    }
}

async fn websocket_tls_scenario(
    tcp_port: u16,
    websocket_port: u16,
    global_cert: &Path,
    websocket_cert: &Path,
) -> Vec<Value> {
    vec![
        websocket_tls_connect_event(
            "tcp_global_certificate",
            format!("nats://localhost:{tcp_port}"),
            global_cert.to_path_buf(),
            tcp_port,
            websocket_port,
        )
        .await,
        websocket_tls_connect_event(
            "tcp_websocket_certificate",
            format!("nats://localhost:{tcp_port}"),
            websocket_cert.to_path_buf(),
            tcp_port,
            websocket_port,
        )
        .await,
        websocket_tls_connect_event(
            "wss_websocket_certificate",
            format!("wss://localhost:{websocket_port}"),
            websocket_cert.to_path_buf(),
            tcp_port,
            websocket_port,
        )
        .await,
        websocket_tls_connect_event(
            "wss_global_certificate",
            format!("wss://localhost:{websocket_port}"),
            global_cert.to_path_buf(),
            tcp_port,
            websocket_port,
        )
        .await,
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_dedicated_tls_and_info_fields_match_reference_nats_server() {
    let reference_client_port = free_port();
    let reference_websocket_port = free_port();
    let candidate_client_port = free_port();
    let candidate_websocket_port = free_port();
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "websocket-dedicated-tls-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&directory).unwrap();
    let (global_cert, global_key) = write_self_signed_server_cert(&directory, "global");
    let (websocket_cert, websocket_key) = write_self_signed_server_cert(&directory, "websocket");
    let config_path = |path: &PathBuf| path.to_string_lossy().replace('\\', "/");
    let global_cert_text = config_path(&global_cert);
    let global_key_text = config_path(&global_key);
    let websocket_cert_text = config_path(&websocket_cert);
    let websocket_key_text = config_path(&websocket_key);
    let config_template = |client_port: u16, websocket_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {client_port}
tls {{
  cert_file: "{global_cert_text}"
  key_file: "{global_key_text}"
}}
websocket {{
  host: "127.0.0.1"
  port: {websocket_port}
  tls {{
    cert_file: "{websocket_cert_text}"
    key_file: "{websocket_key_text}"
  }}
}}
"#
        )
    };
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_client_port, candidate_websocket_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate dedicated WebSocket TLS server");
    let candidate_events = websocket_tls_scenario(
        candidate.addr().port(),
        candidate.websocket_addr().unwrap().port(),
        &global_cert,
        &websocket_cert,
    )
    .await;
    assert_eq!(candidate_events[0]["outcome"], "ok");
    assert_eq!(candidate_events[0]["host"], "127.0.0.1");
    assert_eq!(candidate_events[0]["reported_port"], "tcp");
    assert_eq!(candidate_events[0]["port_matches"], true);
    assert_eq!(candidate_events[0]["tls_required"], true);
    assert_eq!(candidate_events[0]["tls_available"], false);
    assert_ne!(candidate_events[1]["outcome"], "ok");
    assert_eq!(candidate_events[2]["outcome"], "ok");
    assert_eq!(candidate_events[2]["host"], "127.0.0.1");
    assert_eq!(candidate_events[2]["reported_port"], "websocket");
    assert_eq!(candidate_events[2]["port_matches"], true);
    assert_eq!(candidate_events[2]["tls_required"], true);
    assert_eq!(candidate_events[2]["tls_available"], true);
    assert_ne!(candidate_events[3]["outcome"], "ok");

    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!(
            "NATS_RS_REFERENCE_BIN is not set; skipping dedicated WebSocket TLS reference diff"
        );
        candidate.shutdown().await;
        let _ = std::fs::remove_dir_all(&directory);
        return;
    };
    let reference = PathBuf::from(reference);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );
    let reference_config_path = directory.join("reference.conf");
    std::fs::write(
        &reference_config_path,
        config_template(reference_client_port, reference_websocket_port),
    )
    .unwrap();
    let child = Command::new(&reference)
        .arg("-c")
        .arg(&reference_config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn reference nats-server");
    let mut reference_server = ReferenceServer { child, directory };
    wait_for_port(reference_client_port, Some(&mut reference_server.child)).await;
    wait_for_port(reference_websocket_port, Some(&mut reference_server.child)).await;
    let reference_events = websocket_tls_scenario(
        reference_client_port,
        reference_websocket_port,
        &global_cert,
        &websocket_cert,
    )
    .await;
    assert_eq!(
        candidate_events, reference_events,
        "candidate dedicated WebSocket TLS/INFO behavior differs from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}

struct TlsMapPki {
    ca: PathBuf,
    server_cert: PathBuf,
    server_key: PathBuf,
    alice_cert: PathBuf,
    alice_key: PathBuf,
    bob_cert: PathBuf,
    bob_key: PathBuf,
    charlie_cert: PathBuf,
    charlie_key: PathBuf,
    complex_cert: PathBuf,
    complex_key: PathBuf,
}

fn write_tls_map_pki(directory: &Path) -> TlsMapPki {
    let ca_path = directory.join("ca.pem");
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "NATS Map Test CA");
    ca_params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    std::fs::write(&ca_path, ca_cert.pem()).unwrap();

    let server_cert = directory.join("server.pem");
    let server_key_path = directory.join("server.key");
    let server_key = KeyPair::generate().unwrap();
    let mut server_params =
        CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()]).unwrap();
    server_params
        .distinguished_name
        .push(DnType::CommonName, "localhost");
    server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let server = server_params
        .signed_by(&server_key, &ca_cert, &ca_key)
        .unwrap();
    std::fs::write(&server_cert, server.pem()).unwrap();
    std::fs::write(&server_key_path, server_key.serialize_pem()).unwrap();

    let write_client = |name: &str, email: &str| -> (PathBuf, PathBuf) {
        let cert_path = directory.join(format!("{name}.pem"));
        let key_path = directory.join(format!("{name}.key"));
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.distinguished_name.push(DnType::CommonName, name);
        params.subject_alt_names = vec![SanType::Rfc822Name(email.try_into().unwrap())];
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        let cert = params.signed_by(&key, &ca_cert, &ca_key).unwrap();
        std::fs::write(&cert_path, cert.pem()).unwrap();
        std::fs::write(&key_path, key.serialize_pem()).unwrap();
        (cert_path, key_path)
    };
    let (alice_cert, alice_key) = write_client("alice", "alice@example.com");
    let (bob_cert, bob_key) = write_client("bob", "bob@example.com");
    let (charlie_cert, charlie_key) = write_client("charlie", "charlie@example.com");

    let complex_cert = directory.join("complex.pem");
    let complex_key_path = directory.join("complex.key");
    let complex_key = KeyPair::generate().unwrap();
    let mut complex_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    complex_params
        .distinguished_name
        .push(DnType::CommonName, "alice-complex");
    complex_params
        .distinguished_name
        .push(DnType::CountryName, "US");
    complex_params
        .distinguished_name
        .push(DnType::CustomDnType(vec![1, 2, 3, 4, 5]), "custom-one");
    complex_params
        .distinguished_name
        .push(DnType::OrganizationName, "NATS, \"Org\" + A\\B <x> ; #tag ");
    complex_params
        .distinguished_name
        .push(DnType::CustomDnType(vec![2, 5, 4, 5]), "SN-123");
    complex_params
        .distinguished_name
        .push(DnType::StateOrProvinceName, "State");
    complex_params
        .distinguished_name
        .push(DnType::LocalityName, "City");
    complex_params
        .distinguished_name
        .push(DnType::CustomDnType(vec![2, 5, 4, 9]), "Main Street");
    complex_params
        .distinguished_name
        .push(DnType::CustomDnType(vec![2, 5, 4, 17]), "12345");
    complex_params
        .distinguished_name
        .push(DnType::OrganizationalUnitName, "Unit");
    complex_params
        .distinguished_name
        .push(DnType::CustomDnType(vec![1, 2, 3, 4, 6]), "custom-two");
    complex_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    complex_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let complex = complex_params
        .signed_by(&complex_key, &ca_cert, &ca_key)
        .unwrap();
    std::fs::write(&complex_cert, complex.pem()).unwrap();
    std::fs::write(&complex_key_path, complex_key.serialize_pem()).unwrap();

    TlsMapPki {
        ca: ca_path,
        server_cert,
        server_key: server_key_path,
        alice_cert,
        alice_key,
        bob_cert,
        bob_key,
        charlie_cert,
        charlie_key,
        complex_cert,
        complex_key: complex_key_path,
    }
}

async fn tls_map_connect_event(
    name: &str,
    url: String,
    ca: &Path,
    client_certificate: Option<(&Path, &Path)>,
) -> Value {
    let mut options = async_nats::ConnectOptions::new().add_root_certificates(ca.to_path_buf());
    if let Some((certificate, key)) = client_certificate {
        options = options.add_client_certificate(certificate.to_path_buf(), key.to_path_buf());
    }
    match options.connect(url).await {
        Ok(client) => {
            let info = client.server_info();
            client.flush().await.expect("TLS mapped client flush");
            json!({
                "event": name,
                "outcome": "ok",
                "auth_required": info.auth_required,
                "tls_required": info.tls_required,
            })
        }
        Err(error) => json!({
            "event": name,
            "outcome": format!("{:?}", error.kind()),
        }),
    }
}

async fn tls_map_scenario(
    tcp_port: u16,
    websocket_port: u16,
    monitor_port: u16,
    pki: &TlsMapPki,
) -> Vec<Value> {
    let mut events = vec![
        tls_map_connect_event(
            "tcp_alice",
            format!("tls://localhost:{tcp_port}"),
            &pki.ca,
            Some((&pki.alice_cert, &pki.alice_key)),
        )
        .await,
        tls_map_connect_event(
            "tcp_bob",
            format!("tls://localhost:{tcp_port}"),
            &pki.ca,
            Some((&pki.bob_cert, &pki.bob_key)),
        )
        .await,
        tls_map_connect_event(
            "tcp_charlie",
            format!("tls://localhost:{tcp_port}"),
            &pki.ca,
            Some((&pki.charlie_cert, &pki.charlie_key)),
        )
        .await,
        tls_map_connect_event(
            "wss_alice",
            format!("wss://localhost:{websocket_port}"),
            &pki.ca,
            Some((&pki.alice_cert, &pki.alice_key)),
        )
        .await,
        tls_map_connect_event(
            "wss_bob",
            format!("wss://localhost:{websocket_port}"),
            &pki.ca,
            Some((&pki.bob_cert, &pki.bob_key)),
        )
        .await,
        tls_map_connect_event(
            "wss_charlie",
            format!("wss://localhost:{websocket_port}"),
            &pki.ca,
            Some((&pki.charlie_cert, &pki.charlie_key)),
        )
        .await,
        tls_map_connect_event(
            "tcp_no_client_certificate",
            format!("tls://localhost:{tcp_port}"),
            &pki.ca,
            None,
        )
        .await,
        tls_map_connect_event(
            "wss_no_client_certificate",
            format!("wss://localhost:{websocket_port}"),
            &pki.ca,
            None,
        )
        .await,
    ];
    let varz = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "monitor_projection",
        "websocket_tls_map": varz["websocket"]["tls_map"],
        "websocket_no_tls_present": varz["websocket"].get("no_tls").is_some(),
        "top_tls_verify": varz["tls_verify"],
    }));
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_verify_and_map_and_allowed_connection_types_match_reference_nats_server() {
    let reference_client_port = free_port();
    let reference_websocket_port = free_port();
    let reference_monitor_port = free_port();
    let candidate_client_port = free_port();
    let candidate_websocket_port = free_port();
    let candidate_monitor_port = free_port();
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("tls-map-differential-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let pki = write_tls_map_pki(&directory);
    let config_path = |path: &Path| path.to_string_lossy().replace('\\', "/");
    let ca_text = config_path(&pki.ca);
    let server_cert_text = config_path(&pki.server_cert);
    let server_key_text = config_path(&pki.server_key);
    let config_template = |client_port: u16, websocket_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {client_port}
http_port: {monitor_port}
tls {{
  cert_file: "{server_cert_text}"
  key_file: "{server_key_text}"
  ca_file: "{ca_text}"
  verify_and_map: true
}}
websocket {{
  host: "127.0.0.1"
  port: {websocket_port}
  tls {{
    cert_file: "{server_cert_text}"
    key_file: "{server_key_text}"
    ca_file: "{ca_text}"
    verify_and_map: true
  }}
}}
authorization {{
  users: [
    {{ user: "alice@example.com", allowed_connection_types: ["STANDARD", "WEBSOCKET"] }}
    {{ user: "bob@example.com", allowed_connection_types: ["WEBSOCKET"] }}
    {{ user: "charlie@example.com", allowed_connection_types: ["STANDARD"] }}
  ]
}}
"#
        )
    };
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(
            candidate_client_port,
            candidate_websocket_port,
            candidate_monitor_port,
        ),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate TLS map server");
    let candidate_events = tls_map_scenario(
        candidate.addr().port(),
        candidate.websocket_addr().unwrap().port(),
        candidate.monitor_addr().unwrap().port(),
        &pki,
    )
    .await;
    for (index, expected) in [
        ("tcp_alice", true),
        ("tcp_bob", false),
        ("tcp_charlie", true),
        ("wss_alice", true),
        ("wss_bob", true),
        ("wss_charlie", false),
        ("tcp_no_client_certificate", false),
        ("wss_no_client_certificate", false),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            candidate_events[index]["event"], expected.0,
            "unexpected event order"
        );
        assert_eq!(
            candidate_events[index]["outcome"] == "ok",
            expected.1,
            "unexpected TLS map outcome: {}",
            candidate_events[index]
        );
    }
    assert_eq!(candidate_events[8]["websocket_tls_map"], true);
    assert_eq!(candidate_events[8]["websocket_no_tls_present"], false);
    assert_eq!(candidate_events[8]["top_tls_verify"], true);

    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping TLS map reference diff");
        candidate.shutdown().await;
        let _ = std::fs::remove_dir_all(&directory);
        return;
    };
    let reference = PathBuf::from(reference);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );
    let reference_config_path = directory.join("reference.conf");
    std::fs::write(
        &reference_config_path,
        config_template(
            reference_client_port,
            reference_websocket_port,
            reference_monitor_port,
        ),
    )
    .unwrap();
    let child = Command::new(&reference)
        .arg("-c")
        .arg(&reference_config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn reference nats-server");
    let mut reference_server = ReferenceServer { child, directory };
    wait_for_port(reference_client_port, Some(&mut reference_server.child)).await;
    wait_for_port(reference_websocket_port, Some(&mut reference_server.child)).await;
    wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
    let reference_events = tls_map_scenario(
        reference_client_port,
        reference_websocket_port,
        reference_monitor_port,
        &pki,
    )
    .await;
    assert_eq!(
        candidate_events, reference_events,
        "candidate TLS verify_and_map behavior differs from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}

fn write_self_signed_client_cert(directory: &Path, prefix: &str) -> (PathBuf, PathBuf) {
    let cert_path = directory.join(format!("{prefix}.pem"));
    let key_path = directory.join(format!("{prefix}.key"));
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params
        .distinguished_name
        .push(DnType::CommonName, "rogue-client");
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let cert = params.self_signed(&key).unwrap();
    std::fs::write(&cert_path, cert.pem()).unwrap();
    std::fs::write(&key_path, key.serialize_pem()).unwrap();
    (cert_path, key_path)
}

async fn tls_optional_connect_event(
    name: &str,
    url: String,
    ca: &Path,
    client_certificate: Option<(&Path, &Path)>,
) -> Value {
    let mut options = async_nats::ConnectOptions::new().add_root_certificates(ca.to_path_buf());
    if let Some((certificate, key)) = client_certificate {
        options = options.add_client_certificate(certificate.to_path_buf(), key.to_path_buf());
    }
    match options.connect(url).await {
        Ok(client) => {
            let info = client.server_info();
            client.flush().await.expect("optional-verify client flush");
            json!({
                "event": name,
                "outcome": "ok",
                "tls_required": info.tls_required,
                "tls_available": info.tls_available,
            })
        }
        Err(error) => json!({
            "event": name,
            "outcome": format!("{:?}", error.kind()),
        }),
    }
}

async fn tls_optional_scenario(
    tcp_port: u16,
    websocket_port: u16,
    monitor_port: u16,
    pki: &TlsMapPki,
    rogue: &(PathBuf, PathBuf),
) -> Vec<Value> {
    let mut events = Vec::new();
    for (transport, url) in [
        ("tcp", format!("tls://localhost:{tcp_port}")),
        ("wss", format!("wss://localhost:{websocket_port}")),
    ] {
        for (cert_kind, certificate) in [
            ("no_cert", None),
            (
                "valid_cert",
                Some((pki.alice_cert.as_path(), pki.alice_key.as_path())),
            ),
            ("rogue_cert", Some((rogue.0.as_path(), rogue.1.as_path()))),
        ] {
            events.push(
                tls_optional_connect_event(
                    &format!("{transport}_{cert_kind}"),
                    url.clone(),
                    &pki.ca,
                    certificate,
                )
                .await,
            );
        }
    }
    let varz = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "monitor_projection",
        "top_tls_required": varz["tls_required"],
        "top_tls_verify": varz["tls_verify"],
    }));
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_optional_verify_and_monitor_match_reference_nats_server() {
    let base_directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("tls-optional-differential-{}", std::process::id()));
    std::fs::create_dir_all(&base_directory).unwrap();
    let pki = write_tls_map_pki(&base_directory);
    let rogue = write_self_signed_client_cert(&base_directory, "rogue");
    let reference_binary = std::env::var_os("NATS_RS_REFERENCE_BIN").map(PathBuf::from);
    let config_path = |path: &Path| path.to_string_lossy().replace('\\', "/");
    let ca_text = config_path(&pki.ca);
    let server_cert_text = config_path(&pki.server_cert);
    let server_key_text = config_path(&pki.server_key);
    let modes = [
        (
            "global_optional_websocket_required",
            "optional",
            "true",
            false,
        ),
        (
            "global_required_websocket_optional",
            "true",
            "optional",
            true,
        ),
    ];
    for (mode, global_verify, websocket_verify, global_required) in modes {
        let pair_directory = base_directory.join(mode);
        std::fs::create_dir_all(&pair_directory).unwrap();
        let reference_client_port = free_port();
        let reference_websocket_port = free_port();
        let reference_monitor_port = free_port();
        let candidate_client_port = free_port();
        let candidate_websocket_port = free_port();
        let candidate_monitor_port = free_port();
        let config_template = |client_port: u16, websocket_port: u16, monitor_port: u16| {
            format!(
                r#"host: "127.0.0.1"
port: {client_port}
http_port: {monitor_port}
tls {{
  cert_file: "{server_cert_text}"
  key_file: "{server_key_text}"
  ca_file: "{ca_text}"
  verify: {global_verify}
}}
websocket {{
  host: "127.0.0.1"
  port: {websocket_port}
  tls {{
    cert_file: "{server_cert_text}"
    key_file: "{server_key_text}"
    ca_file: "{ca_text}"
    verify: {websocket_verify}
  }}
}}
"#
            )
        };
        let candidate_config_path = pair_directory.join("candidate.conf");
        std::fs::write(
            &candidate_config_path,
            config_template(
                candidate_client_port,
                candidate_websocket_port,
                candidate_monitor_port,
            ),
        )
        .unwrap();
        let mut candidate_config = ServerConfig::default();
        candidate_config
            .load_config_file(&candidate_config_path)
            .unwrap();
        let candidate = Server::start(candidate_config)
            .await
            .expect("start candidate optional TLS server");
        let candidate_events = tls_optional_scenario(
            candidate.addr().port(),
            candidate.websocket_addr().unwrap().port(),
            candidate.monitor_addr().unwrap().port(),
            &pki,
            &rogue,
        )
        .await;
        let transport_optional = |transport: &str| {
            if global_required {
                transport == "wss"
            } else {
                transport == "tcp"
            }
        };
        for (index, (transport, cert_kind)) in [
            ("tcp", "no_cert"),
            ("tcp", "valid_cert"),
            ("tcp", "rogue_cert"),
            ("wss", "no_cert"),
            ("wss", "valid_cert"),
            ("wss", "rogue_cert"),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(
                candidate_events[index]["event"],
                format!("{transport}_{cert_kind}"),
                "unexpected event order for {mode}"
            );
            let expected_ok = match cert_kind {
                "no_cert" => transport_optional(transport),
                "valid_cert" => true,
                _ => false,
            };
            assert_eq!(
                candidate_events[index]["outcome"] == "ok",
                expected_ok,
                "unexpected optional TLS outcome for {mode}: {}",
                candidate_events[index]
            );
            if expected_ok {
                assert_eq!(candidate_events[index]["tls_required"], true);
                assert_eq!(candidate_events[index]["tls_available"], transport == "wss");
            }
        }
        assert_eq!(candidate_events[6]["top_tls_required"], true);
        assert_eq!(
            candidate_events[6]["top_tls_verify"],
            if global_required {
                json!(true)
            } else {
                Value::Null
            }
        );

        let Some(reference) = reference_binary.as_ref() else {
            eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping optional TLS reference diff");
            candidate.shutdown().await;
            let _ = std::fs::remove_dir_all(&pair_directory);
            continue;
        };
        assert!(
            reference.is_file(),
            "missing reference binary {reference:?}"
        );
        let reference_config_path = pair_directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(
                reference_client_port,
                reference_websocket_port,
                reference_monitor_port,
            ),
        )
        .unwrap();
        let child = Command::new(reference)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: pair_directory,
        };
        wait_for_port(reference_client_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_websocket_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let reference_events = tls_optional_scenario(
            reference_client_port,
            reference_websocket_port,
            reference_monitor_port,
            &pki,
            &rogue,
        )
        .await;
        assert_eq!(
            candidate_events, reference_events,
            "candidate optional TLS behavior differs from nats-server v2.15.4 for {mode}"
        );
        candidate.shutdown().await;
        drop(reference_server);
    }
    let _ = std::fs::remove_dir_all(&base_directory);
}

fn certificate_spki_sha256(path: &Path) -> String {
    let pem = std::fs::read(path).unwrap();
    let (_, pem) = x509_parser::pem::parse_x509_pem(&pem).unwrap();
    let (_, certificate) = x509_parser::parse_x509_certificate(&pem.contents).unwrap();
    let digest = Sha256::digest(certificate.tbs_certificate.subject_pki.raw);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

async fn pinned_cert_scenario(
    tcp_port: u16,
    websocket_port: u16,
    monitor_port: u16,
    pki: &TlsMapPki,
) -> Vec<Value> {
    let mut events = vec![
        tls_optional_connect_event(
            "tcp_pinned_certificate",
            format!("tls://localhost:{tcp_port}"),
            &pki.ca,
            Some((&pki.alice_cert, &pki.alice_key)),
        )
        .await,
        tls_optional_connect_event(
            "tcp_other_certificate",
            format!("tls://localhost:{tcp_port}"),
            &pki.ca,
            Some((&pki.bob_cert, &pki.bob_key)),
        )
        .await,
        tls_optional_connect_event(
            "tcp_no_certificate",
            format!("tls://localhost:{tcp_port}"),
            &pki.ca,
            None,
        )
        .await,
        tls_optional_connect_event(
            "wss_pinned_certificate",
            format!("wss://localhost:{websocket_port}"),
            &pki.ca,
            Some((&pki.alice_cert, &pki.alice_key)),
        )
        .await,
        tls_optional_connect_event(
            "wss_other_certificate",
            format!("wss://localhost:{websocket_port}"),
            &pki.ca,
            Some((&pki.bob_cert, &pki.bob_key)),
        )
        .await,
        tls_optional_connect_event(
            "wss_no_certificate",
            format!("wss://localhost:{websocket_port}"),
            &pki.ca,
            None,
        )
        .await,
    ];
    let varz = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "monitor_projection",
        "websocket_tls_pinned_certs": varz["websocket"]["tls_pinned_certs"],
        "top_tls_verify": varz["tls_verify"],
    }));
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_pinned_certificates_match_reference_nats_server() {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("tls-pinned-differential-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let pki = write_tls_map_pki(&directory);
    let alice_pin = certificate_spki_sha256(&pki.alice_cert);
    let bob_pin = certificate_spki_sha256(&pki.bob_cert);
    let config_path = |path: &Path| path.to_string_lossy().replace('\\', "/");
    let ca_text = config_path(&pki.ca);
    let server_cert_text = config_path(&pki.server_cert);
    let server_key_text = config_path(&pki.server_key);
    let config_template = |client_port: u16, websocket_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {client_port}
http_port: {monitor_port}
tls {{
  cert_file: "{server_cert_text}"
  key_file: "{server_key_text}"
  ca_file: "{ca_text}"
  verify: true
  pinned_certs: ["{alice_pin}"]
}}
websocket {{
  host: "127.0.0.1"
  port: {websocket_port}
  tls {{
    cert_file: "{server_cert_text}"
    key_file: "{server_key_text}"
    ca_file: "{ca_text}"
    verify: true
    pinned_certs: ["{bob_pin}"]
  }}
}}
"#
        )
    };
    let reference_client_port = free_port();
    let reference_websocket_port = free_port();
    let reference_monitor_port = free_port();
    let candidate_client_port = free_port();
    let candidate_websocket_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(
            candidate_client_port,
            candidate_websocket_port,
            candidate_monitor_port,
        ),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate pinned cert server");
    let candidate_events = pinned_cert_scenario(
        candidate.addr().port(),
        candidate.websocket_addr().unwrap().port(),
        candidate.monitor_addr().unwrap().port(),
        &pki,
    )
    .await;
    assert_eq!(candidate_events[0]["outcome"], "ok");
    assert_ne!(candidate_events[1]["outcome"], "ok");
    assert_ne!(candidate_events[2]["outcome"], "ok");
    assert_eq!(candidate_events[3]["outcome"], "ok");
    assert_eq!(candidate_events[4]["outcome"], "ok");
    assert_ne!(candidate_events[5]["outcome"], "ok");
    assert_eq!(
        candidate_events[6]["websocket_tls_pinned_certs"],
        json!([bob_pin])
    );
    assert_eq!(candidate_events[6]["top_tls_verify"], true);

    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping pinned cert reference diff");
        candidate.shutdown().await;
        let _ = std::fs::remove_dir_all(&directory);
        return;
    };
    let reference = PathBuf::from(reference);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );
    let reference_config_path = directory.join("reference.conf");
    std::fs::write(
        &reference_config_path,
        config_template(
            reference_client_port,
            reference_websocket_port,
            reference_monitor_port,
        ),
    )
    .unwrap();
    let child = Command::new(&reference)
        .arg("-c")
        .arg(&reference_config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn reference nats-server");
    let mut reference_server = ReferenceServer { child, directory };
    wait_for_port(reference_client_port, Some(&mut reference_server.child)).await;
    wait_for_port(reference_websocket_port, Some(&mut reference_server.child)).await;
    wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
    let reference_events = pinned_cert_scenario(
        reference_client_port,
        reference_websocket_port,
        reference_monitor_port,
        &pki,
    )
    .await;
    assert_eq!(
        candidate_events, reference_events,
        "candidate pinned certificate behavior differs from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}

async fn allow_non_tls_connect_event(name: &str, url: String, root: Option<&Path>) -> Value {
    let mut options = async_nats::ConnectOptions::new();
    if let Some(root) = root {
        options = options.add_root_certificates(root.to_path_buf());
    }
    match options.connect(url).await {
        Ok(client) => {
            let info = client.server_info();
            client.flush().await.expect("allow_non_tls client flush");
            json!({
                "event": name,
                "outcome": "ok",
                "tls_required": info.tls_required,
                "tls_available": info.tls_available,
            })
        }
        Err(error) => json!({
            "event": name,
            "outcome": format!("{:?}", error.kind()),
        }),
    }
}

async fn allow_non_tls_scenario(
    tcp_port: u16,
    monitor_port: u16,
    server_cert: &Path,
    wrong_cert: &Path,
) -> Vec<Value> {
    let mut events = vec![
        allow_non_tls_connect_event("plaintext", format!("nats://localhost:{tcp_port}"), None)
            .await,
        allow_non_tls_connect_event(
            "tls_with_server_ca",
            format!("tls://localhost:{tcp_port}"),
            Some(server_cert),
        )
        .await,
        allow_non_tls_connect_event(
            "tls_with_wrong_ca",
            format!("tls://localhost:{tcp_port}"),
            Some(wrong_cert),
        )
        .await,
    ];
    let varz = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "monitor_projection",
        "top_tls_required": varz["tls_required"],
        "top_tls_verify": varz["tls_verify"],
    }));
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn allow_non_tls_tcp_listener_matches_reference_nats_server() {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("allow-non-tls-differential-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let (server_cert, server_key) = write_self_signed_server_cert(&directory, "server");
    let (wrong_cert, _wrong_key) = write_self_signed_server_cert(&directory, "wrong");
    let config_path = |path: &Path| path.to_string_lossy().replace('\\', "/");
    let server_cert_text = config_path(&server_cert);
    let server_key_text = config_path(&server_key);
    let config_template = |client_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {client_port}
http_port: {monitor_port}
allow_non_tls: true
tls {{
  cert_file: "{server_cert_text}"
  key_file: "{server_key_text}"
}}
"#
        )
    };
    let reference_client_port = free_port();
    let reference_monitor_port = free_port();
    let candidate_client_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_client_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate allow_non_tls server");
    let candidate_events = allow_non_tls_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
        &server_cert,
        &wrong_cert,
    )
    .await;
    assert_eq!(candidate_events[0]["outcome"], "ok");
    assert_eq!(candidate_events[0]["tls_required"], false);
    assert_eq!(candidate_events[0]["tls_available"], true);
    assert_eq!(candidate_events[1]["outcome"], "ok");
    assert_eq!(candidate_events[1]["tls_required"], false);
    assert_eq!(candidate_events[1]["tls_available"], true);
    assert_ne!(candidate_events[2]["outcome"], "ok");
    assert_eq!(candidate_events[3]["top_tls_required"], Value::Null);
    assert_eq!(candidate_events[3]["top_tls_verify"], Value::Null);

    let Some(reference) = std::env::var_os("NATS_RS_REFERENCE_BIN") else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping allow_non_tls reference diff");
        candidate.shutdown().await;
        let _ = std::fs::remove_dir_all(&directory);
        return;
    };
    let reference = PathBuf::from(reference);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );
    let reference_config_path = directory.join("reference.conf");
    std::fs::write(
        &reference_config_path,
        config_template(reference_client_port, reference_monitor_port),
    )
    .unwrap();
    let child = Command::new(&reference)
        .arg("-c")
        .arg(&reference_config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn reference nats-server");
    let mut reference_server = ReferenceServer { child, directory };
    wait_for_port(reference_client_port, Some(&mut reference_server.child)).await;
    wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
    let reference_events = allow_non_tls_scenario(
        reference_client_port,
        reference_monitor_port,
        &server_cert,
        &wrong_cert,
    )
    .await;
    assert_eq!(
        candidate_events, reference_events,
        "candidate allow_non_tls behavior differs from nats-server v2.15.4"
    );

    candidate.shutdown().await;
    drop(reference_server);
}

fn bcrypt_hash_with_prefix(password: &str, prefix: &str) -> String {
    let hash = bcrypt::hash(password, 4).expect("bcrypt hash");
    format!("{prefix}{}", &hash[4..])
}

async fn bcrypt_auth_scenario(
    port: u16,
    monitor_port: u16,
    case_name: &str,
    username: Option<&str>,
    correct_password: Option<&str>,
    token: Option<&str>,
) -> Vec<Value> {
    let url = format!("nats://127.0.0.1:{port}");
    let mut events = Vec::new();
    let correct = match (username, token) {
        (Some(username), None) => {
            async_nats::ConnectOptions::new()
                .user_and_password(
                    username.to_owned(),
                    correct_password.unwrap_or("").to_owned(),
                )
                .connect(url.clone())
                .await
        }
        (None, Some(token)) => {
            async_nats::ConnectOptions::new()
                .token(token.to_owned())
                .connect(url.clone())
                .await
        }
        _ => unreachable!(),
    };
    match correct {
        Ok(client) => {
            events.push(json!({
                "event": format!("{case_name}_correct"),
                "outcome": "ok",
            }));
            let connz = http_json(monitor_port, "/connz?auth=1").await;
            events.push(json!({
                "event": format!("{case_name}_connz"),
                "authorized_user": connz["connections"][0]["authorized_user"],
            }));
            drop(client);
        }
        Err(error) => events.push(json!({
            "event": format!("{case_name}_correct"),
            "outcome": format!("{:?}", error.kind()),
        })),
    }
    let wrong = match (username, token) {
        (Some(username), None) => {
            async_nats::ConnectOptions::new()
                .user_and_password(username.to_owned(), "wrong-password".to_owned())
                .connect(url.clone())
                .await
        }
        (None, Some(_)) => {
            async_nats::ConnectOptions::new()
                .token("wrong-token".to_owned())
                .connect(url)
                .await
        }
        _ => unreachable!(),
    };
    events.push(json!({
        "event": format!("{case_name}_wrong"),
        "outcome": match wrong {
            Ok(_) => "ok".to_owned(),
            Err(error) => format!("{:?}", error.kind()),
        },
    }));
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bcrypt_password_and_token_auth_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("bcrypt-auth-differential-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let user_hash = bcrypt_hash_with_prefix("bcryptpw", "$2b$");
    let simple_hash = bcrypt_hash_with_prefix("simplepw", "$2a$");
    let token_hash = bcrypt_hash_with_prefix("tokenpw", "$2y$");
    let cases = [
        (
            "users_bcrypt",
            format!(
                "\nauthorization {{\n  users: [ {{ user: \"bcryptuser\", password: \"{user_hash}\" }} ]\n}}\n"
            ),
            Some("bcryptuser"),
            Some("bcryptpw"),
            None,
            Some("bcryptuser"),
        ),
        (
            "simple_bcrypt",
            format!("\nauthorization {{ user: \"simpleuser\", password: \"{simple_hash}\" }}\n"),
            Some("simpleuser"),
            Some("simplepw"),
            None,
            Some("simpleuser"),
        ),
        (
            "token_bcrypt",
            format!("\nauthorization {{ token: \"{token_hash}\" }}\n"),
            None,
            None,
            Some("tokenpw"),
            None,
        ),
    ];
    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut candidate_events = Vec::new();
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    for (case_name, auth_block, username, password, token, expected_user) in cases {
        let directory = root.join(case_name);
        std::fs::create_dir_all(&directory).unwrap();
        let config_template = |client_port: u16, monitor_port: u16| {
            format!(
                r#"host: "127.0.0.1"
port: {client_port}
http_port: {monitor_port}
{auth_block}"#
            )
        };
        let candidate_port = free_port();
        let candidate_monitor_port = free_port();
        let candidate_config_path = directory.join("candidate.conf");
        std::fs::write(
            &candidate_config_path,
            config_template(candidate_port, candidate_monitor_port),
        )
        .unwrap();
        let mut candidate_config = ServerConfig::default();
        candidate_config
            .load_config_file(&candidate_config_path)
            .unwrap();
        let candidate = Server::start(candidate_config)
            .await
            .expect("start candidate bcrypt server");
        let events = bcrypt_auth_scenario(
            candidate.addr().port(),
            candidate.monitor_addr().unwrap().port(),
            case_name,
            username,
            password,
            token,
        )
        .await;
        assert_eq!(
            events[0]["outcome"], "ok",
            "case {case_name} correct credentials"
        );
        if let Some(expected_user) = expected_user {
            assert_eq!(
                events[1]["authorized_user"], expected_user,
                "case {case_name} authorized_user"
            );
        }
        assert_ne!(
            events[2]["outcome"], "ok",
            "case {case_name} wrong credentials"
        );
        candidate_events.extend(events);
        candidate.shutdown().await;

        if let Some(reference) = reference.as_ref() {
            let reference_path = PathBuf::from(reference.as_os_str());
            assert!(
                reference_path.is_file(),
                "missing reference binary {reference_path:?}"
            );
            let reference_port = free_port();
            let reference_monitor_port = free_port();
            let reference_config_path = directory.join("reference.conf");
            std::fs::write(
                &reference_config_path,
                config_template(reference_port, reference_monitor_port),
            )
            .unwrap();
            let child = Command::new(&reference_path)
                .arg("-c")
                .arg(&reference_config_path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn reference nats-server");
            let mut reference_server = ReferenceServer {
                child,
                directory: directory.clone(),
            };
            wait_for_port(reference_port, Some(&mut reference_server.child)).await;
            wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
            let events = bcrypt_auth_scenario(
                reference_port,
                reference_monitor_port,
                case_name,
                username,
                password,
                token,
            )
            .await;
            reference_events.extend(events);
            reference_servers.push(reference_server);
        }
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate bcrypt auth behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping bcrypt auth reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn websocket_advertise_scenario(
    tcp_port: u16,
    ws_port: u16,
    monitor_port: u16,
    case_name: &str,
) -> Vec<Value> {
    let ws_client = async_nats::ConnectOptions::new()
        .connect(format!("ws://127.0.0.1:{ws_port}"))
        .await
        .expect("official async-nats websocket client connects");
    let ws_urls = ws_client.server_info().connect_urls.clone();
    let tcp_client = async_nats::ConnectOptions::new()
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats TCP client connects");
    let tcp_urls = tcp_client.server_info().connect_urls.clone();
    let varz = http_json(monitor_port, "/varz").await;
    vec![
        json!({
            "event": format!("{case_name}_ws_info"),
            "outcome": "ok",
            "connect_urls": ws_urls,
        }),
        json!({
            "event": format!("{case_name}_tcp_info"),
            "outcome": "ok",
            "connect_urls": tcp_urls,
        }),
        json!({
            "event": format!("{case_name}_varz"),
            "websocket_advertise": varz["websocket"]["advertise"],
            "top_ws_connect_urls": varz["ws_connect_urls"],
            "top_connect_urls": varz["connect_urls"],
        }),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_advertise_and_varz_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("ws-advertise-differential-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();

    let mut invalid = ServerConfig::default();
    invalid
        .apply_config_text(
            r#"host: "127.0.0.1"
port: 0
websocket {
  host: "127.0.0.1"
  port: -1
  no_tls: true
  advertise: "ws.example.test:notaport"
}
"#,
        )
        .unwrap();
    let error = Server::start(invalid)
        .await
        .err()
        .expect("invalid websocket advertise must fail startup");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);

    let cases = [
        ("advertise_host_only", Some("ws.example.test")),
        ("advertise_host_port", Some("ws.example.test:9443")),
        ("no_advertise", None),
    ];
    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut candidate_events = Vec::new();
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    for (case_name, advertise) in cases {
        let directory = root.join(case_name);
        std::fs::create_dir_all(&directory).unwrap();
        let config_template = |tcp_port: u16, ws_port: u16, monitor_port: u16| {
            let advertise_line = advertise
                .map(|value| format!("  advertise: \"{value}\"\n"))
                .unwrap_or_default();
            format!(
                r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
websocket {{
  host: "127.0.0.1"
  port: {ws_port}
  no_tls: true
{advertise_line}}}
"#
            )
        };
        let candidate_tcp_port = free_port();
        let candidate_ws_port = free_port();
        let candidate_monitor_port = free_port();
        let candidate_config_path = directory.join("candidate.conf");
        std::fs::write(
            &candidate_config_path,
            config_template(
                candidate_tcp_port,
                candidate_ws_port,
                candidate_monitor_port,
            ),
        )
        .unwrap();
        let mut candidate_config = ServerConfig::default();
        candidate_config
            .load_config_file(&candidate_config_path)
            .unwrap();
        let candidate = Server::start(candidate_config)
            .await
            .expect("start candidate ws advertise server");
        let events = websocket_advertise_scenario(
            candidate.addr().port(),
            candidate.websocket_addr().unwrap().port(),
            candidate.monitor_addr().unwrap().port(),
            case_name,
        )
        .await;
        assert_eq!(events[0]["outcome"], "ok", "case {case_name} WS client");
        assert_eq!(
            events[0]["connect_urls"],
            json!(Vec::<String>::new()),
            "case {case_name} standalone WS INFO connect_urls"
        );
        assert_eq!(events[1]["outcome"], "ok", "case {case_name} TCP client");
        assert_eq!(
            events[1]["connect_urls"],
            json!(Vec::<String>::new()),
            "case {case_name} TCP INFO connect_urls"
        );
        assert_eq!(
            events[2]["websocket_advertise"],
            json!(advertise),
            "case {case_name} varz websocket.advertise"
        );
        assert_eq!(events[2]["top_ws_connect_urls"], Value::Null);
        assert_eq!(events[2]["top_connect_urls"], Value::Null);
        candidate_events.extend(events);
        candidate.shutdown().await;

        if let Some(reference) = reference.as_ref() {
            let reference_path = PathBuf::from(reference.as_os_str());
            assert!(
                reference_path.is_file(),
                "missing reference binary {reference_path:?}"
            );
            let reference_tcp_port = free_port();
            let reference_ws_port = free_port();
            let reference_monitor_port = free_port();
            let reference_config_path = directory.join("reference.conf");
            std::fs::write(
                &reference_config_path,
                config_template(
                    reference_tcp_port,
                    reference_ws_port,
                    reference_monitor_port,
                ),
            )
            .unwrap();
            let child = Command::new(&reference_path)
                .arg("-c")
                .arg(&reference_config_path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn reference nats-server");
            let mut reference_server = ReferenceServer {
                child,
                directory: directory.clone(),
            };
            wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
            wait_for_port(reference_ws_port, Some(&mut reference_server.child)).await;
            wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
            let events = websocket_advertise_scenario(
                reference_tcp_port,
                reference_ws_port,
                reference_monitor_port,
                case_name,
            )
            .await;
            reference_events.extend(events);
            reference_servers.push(reference_server);
        }
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate websocket advertise behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping websocket advertise reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

fn tls_client_config_with_versions_and_tls12_suites(
    root: &Path,
    versions: &[&'static rustls::SupportedProtocolVersion],
    tls12_suites: &[rustls::CipherSuite],
) -> rustls::ClientConfig {
    let mut roots = rustls::RootCertStore::empty();
    let mut reader = std::io::BufReader::new(std::fs::File::open(root).unwrap());
    for certificate in rustls_pemfile::certs(&mut reader) {
        roots.add(certificate.unwrap()).unwrap();
    }
    #[allow(deprecated)]
    let mut provider = rustls::crypto::ring::default_provider();
    provider.cipher_suites.retain(|suite| {
        matches!(suite, rustls::SupportedCipherSuite::Tls13(_))
            || tls12_suites.contains(&suite.suite())
    });
    rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(provider))
        .with_protocol_versions(versions)
        .expect("client protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth()
}

async fn tls_cipher_probe(
    port: u16,
    root: &Path,
    versions: &[&'static rustls::SupportedProtocolVersion],
    tls12_suites: &[rustls::CipherSuite],
) -> Value {
    let config = std::sync::Arc::new(tls_client_config_with_versions_and_tls12_suites(
        root,
        versions,
        tls12_suites,
    ));
    let probe = async {
        let mut stream = tokio::net::TcpStream::connect(("localhost", port))
            .await
            .ok()?;
        // NATS sends its plaintext INFO before the TLS upgrade on this path.
        let mut info = Vec::new();
        loop {
            let mut byte = [0u8; 1];
            if stream.read(&mut byte).await.ok()? == 0 {
                return None;
            }
            info.push(byte[0]);
            if info.ends_with(b"\r\n") {
                break;
            }
            if info.len() > 65_536 {
                return None;
            }
        }
        let server_name = rustls::pki_types::ServerName::try_from("localhost")
            .ok()?
            .to_owned();
        let connector = tokio_rustls::TlsConnector::from(config);
        match connector.connect(server_name, stream).await {
            Ok(stream) => {
                let cipher = stream
                    .get_ref()
                    .1
                    .negotiated_cipher_suite()
                    .map(|suite| format!("{:?}", suite.suite()));
                Some(json!({
                    "handshake_ok": true,
                    "cipher": cipher,
                }))
            }
            Err(_) => Some(json!({
                "handshake_ok": false,
                "cipher": Value::Null,
            })),
        }
    };
    match tokio::time::timeout(Duration::from_secs(3), probe).await {
        Ok(Some(value)) => value,
        _ => json!({
            "handshake_ok": false,
            "cipher": Value::Null,
        }),
    }
}

async fn tls_cipher_suite_scenario(
    port: u16,
    root: &Path,
    case_name: &str,
    matched_suite: Option<rustls::CipherSuite>,
    mismatch_suite: Option<rustls::CipherSuite>,
) -> Vec<Value> {
    let url = format!("tls://localhost:{port}");
    let mut events =
        vec![tls_min_version_event(&format!("{case_name}_nats_client"), url, root).await];
    if let Some(suite) = matched_suite {
        events.push(json!({
            "event": format!("{case_name}_tls12_match"),
            "probe": tls_cipher_probe(port, root, &[&rustls::version::TLS12], &[suite]).await,
        }));
    }
    if let Some(suite) = mismatch_suite {
        events.push(json!({
            "event": format!("{case_name}_tls12_mismatch"),
            "probe": tls_cipher_probe(port, root, &[&rustls::version::TLS12], &[suite]).await,
        }));
    }
    if matched_suite.is_none() {
        events.push(json!({
            "event": format!("{case_name}_tls12_denied"),
            "probe": tls_cipher_probe(
                port,
                root,
                &[&rustls::version::TLS12],
                &[rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256],
            )
            .await,
        }));
    }
    events.push(json!({
        "event": format!("{case_name}_tls13"),
        "probe": tls_cipher_probe(port, root, &[&rustls::version::TLS13], &[]).await,
    }));
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_cipher_suites_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("tls-cipher-differential-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let cases: [(
        &str,
        &str,
        Option<rustls::CipherSuite>,
        Option<rustls::CipherSuite>,
    ); 4] = [
        (
            "cipher_ecdsa_aes128",
            "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
            Some(rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256),
            Some(rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384),
        ),
        (
            "cipher_ecdsa_aes256",
            "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
            Some(rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384),
            Some(rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256),
        ),
        (
            "cipher_ecdsa_chacha",
            "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256",
            Some(rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256),
            Some(rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256),
        ),
        (
            "cipher_tls13_name_only",
            "TLS_AES_128_GCM_SHA256",
            None,
            None,
        ),
    ];
    let mut candidate_events = Vec::new();
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    for (case_name, suite_name, matched_suite, mismatch_suite) in cases {
        let directory = root.join(case_name);
        std::fs::create_dir_all(&directory).unwrap();
        let (server_cert, server_key) = write_self_signed_server_cert(&directory, "server");
        let config_path = |path: &Path| path.to_string_lossy().replace('\\', "/");
        let server_cert_text = config_path(&server_cert);
        let server_key_text = config_path(&server_key);
        let config_template = |port: u16| {
            format!(
                r#"host: "127.0.0.1"
port: {port}
tls {{
  cert_file: "{server_cert_text}"
  key_file: "{server_key_text}"
  cipher_suites: ["{suite_name}"]
}}
"#
            )
        };
        let candidate_port = free_port();
        let candidate_config_path = directory.join("candidate.conf");
        std::fs::write(&candidate_config_path, config_template(candidate_port)).unwrap();
        let mut candidate_config = ServerConfig::default();
        candidate_config
            .load_config_file(&candidate_config_path)
            .unwrap();
        let candidate = Server::start(candidate_config)
            .await
            .expect("start candidate cipher suite server");
        let events = tls_cipher_suite_scenario(
            candidate.addr().port(),
            &server_cert,
            case_name,
            matched_suite,
            mismatch_suite,
        )
        .await;
        assert_eq!(
            events[0]["outcome"], "ok",
            "case {case_name} official async-nats client"
        );
        if let Some(suite) = matched_suite {
            assert_eq!(
                events[1]["probe"]["handshake_ok"], true,
                "case {case_name} matched TLS1.2 suite"
            );
            assert_eq!(
                events[1]["probe"]["cipher"],
                json!(format!("{:?}", suite)),
                "case {case_name} negotiated TLS1.2 suite"
            );
            assert_eq!(
                events[2]["probe"]["handshake_ok"], false,
                "case {case_name} mismatched TLS1.2 suite must fail"
            );
            assert_eq!(
                events[3]["probe"]["handshake_ok"], true,
                "case {case_name} TLS1.3 remains enabled"
            );
        } else {
            assert_eq!(
                events[1]["probe"]["handshake_ok"], false,
                "case {case_name} TLS1.2 must be disabled by TLS1.3-only names"
            );
            assert_eq!(
                events[2]["probe"]["handshake_ok"], true,
                "case {case_name} TLS1.3 probe"
            );
        }
        candidate_events.extend(events);
        candidate.shutdown().await;

        if let Some(reference) = reference.as_ref() {
            let reference_path = PathBuf::from(reference.as_os_str());
            assert!(
                reference_path.is_file(),
                "missing reference binary {reference_path:?}"
            );
            let reference_port = free_port();
            let reference_config_path = directory.join("reference.conf");
            std::fs::write(&reference_config_path, config_template(reference_port)).unwrap();
            let child = Command::new(&reference_path)
                .arg("-c")
                .arg(&reference_config_path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn reference nats-server");
            let mut reference_server = ReferenceServer {
                child,
                directory: directory.clone(),
            };
            wait_for_port(reference_port, Some(&mut reference_server.child)).await;
            let events = tls_cipher_suite_scenario(
                reference_port,
                &server_cert,
                case_name,
                matched_suite,
                mismatch_suite,
            )
            .await;
            reference_events.extend(events);
            reference_servers.push(reference_server);
        }
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate TLS cipher-suite behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping TLS cipher-suite reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s68_slow_client(port: u16, name: &str) -> TcpStream {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )
    .unwrap();
    socket.set_recv_buffer_size(128).unwrap();
    let address = socket2::SockAddr::from(SocketAddr::from(([127, 0, 0, 1], port)));
    socket.connect(&address).unwrap();
    socket.set_nonblocking(true).unwrap();
    let std_stream: std::net::TcpStream = socket.into();
    let mut stream = TcpStream::from_std(std_stream).unwrap();

    let mut info = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut byte))
            .await
            .expect("slow client INFO timeout")
            .expect("slow client INFO read");
        info.push(byte[0]);
        if info.ends_with(b"\r\n") {
            break;
        }
    }
    let connect = format!(
        "CONNECT {{\"verbose\":false,\"pedantic\":false,\"user\":\"slow\",\"pass\":\"slowpw\",\"name\":\"{name}\",\"protocol\":1,\"headers\":true}}\r\nSUB slow 1\r\nPING\r\n"
    );
    stream.write_all(connect.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut byte))
            .await
            .expect("slow client PONG timeout")
            .expect("slow client PONG read");
        response.push(byte[0]);
        if response.ends_with(b"PONG\r\n") {
            break;
        }
    }
    // Stop reading from here. The server will keep queuing messages until its
    // MaxPending limit is exceeded.
    stream
}

async fn s68_connect(port: u16, name: &str) -> async_nats::Client {
    async_nats::ConnectOptions::new()
        .name(name)
        .user_and_password("pub".into(), "pubpw".into())
        .connect(format!("nats://127.0.0.1:{port}"))
        .await
        .expect("official async-nats S68 publisher connects")
}

async fn s68_wait_slow_consumer(monitor_port: u16) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let value = http_json(monitor_port, "/varz").await;
        if value["slow_consumers"].as_u64() == Some(1) {
            return value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "slow_consumers did not become 1: {value}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn connz_s68_record_view(connection: &Value) -> Value {
    json!({
        "name": connection.get("name").cloned().unwrap_or(Value::Null),
        "authorized_user": connection
            .get("authorized_user")
            .cloned()
            .unwrap_or(Value::Null),
        "reason": connection.get("reason").cloned().unwrap_or(Value::Null),
        "stop_present": connection.get("stop").is_some(),
        "subscriptions": connection["subscriptions"],
        "subscriptions_list": connection
            .get("subscriptions_list")
            .cloned()
            .unwrap_or(Value::Null),
    })
}

fn connz_s68_page_view(payload: &Value) -> Value {
    let connections = payload["connections"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    json!({
        "num_connections": payload["num_connections"],
        "total": payload["total"],
        "offset": payload["offset"],
        "limit": payload["limit"],
        "connections": connections
            .iter()
            .map(connz_s68_record_view)
            .collect::<Vec<_>>(),
    })
}

async fn s68_slow_consumer_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    let initial_varz = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "initial_varz",
        "max_pending": initial_varz["max_pending"],
        "slow_consumers": initial_varz["slow_consumers"],
    }));

    let slow_stream = s68_slow_client(tcp_port, "s68-slow").await;
    let publisher = s68_connect(tcp_port, "s68-pub").await;
    let payload = Bytes::from(vec![b'x'; 65_536]);
    for _ in 0..256 {
        publisher
            .publish("slow", payload.clone())
            .await
            .expect("publisher publish");
    }
    let flush_ok = publisher.flush().await.is_ok();
    events.push(json!({
        "event": "publisher_flush_ok",
        "flush_ok": flush_ok,
    }));

    let slow_varz = s68_wait_slow_consumer(monitor_port).await;
    events.push(json!({
        "event": "slow_consumer_varz",
        "max_pending": slow_varz["max_pending"],
        "slow_consumers": slow_varz["slow_consumers"],
    }));

    let closed = wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&user=slow&subs=1&auth=1",
        &["s68-slow"],
        1,
    )
    .await;
    events.push(json!({
        "event": "closed_slow_record",
        "connz": connz_s68_page_view(&closed),
    }));

    let open_after_slow =
        wait_connz_names_and_total(monitor_port, "/connz?auth=1", &["s68-pub"], 1).await;
    events.push(json!({
        "event": "open_after_slow",
        "connz": connz_s68_page_view(&open_after_slow),
    }));

    let after = s68_connect(tcp_port, "s68-after").await;
    let after_ok = after.flush().await.is_ok();
    events.push(json!({
        "event": "after_slow_connect",
        "outcome": if after_ok { "ok" } else { "flush_error" },
    }));

    drop(publisher);
    drop(after);
    drop(slow_stream);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn max_pending_and_slow_consumer_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("max-pending-differential-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("max_pending");
    std::fs::create_dir_all(&directory).unwrap();

    let mut invalid = ServerConfig::default();
    invalid
        .apply_config_text("max_payload: 2048\nmax_pending: 1024\n")
        .unwrap();
    let error = Server::start(invalid)
        .await
        .err()
        .expect("max_payload > max_pending must fail startup");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert!(
        error
            .to_string()
            .contains("cannot be higher than max_pending"),
        "unexpected validation error: {error}"
    );

    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
max_payload: 65536
max_pending: 65536
authorization {{
  users: [
    {{ user: "slow", password: "slowpw" }}
    {{ user: "pub", password: "pubpw" }}
  ]
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S68 server");
    let candidate_events = s68_slow_consumer_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events =
            s68_slow_consumer_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate max_pending/slow-consumer behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping max_pending reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s69_slow_client(port: u16) -> TcpStream {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )
    .unwrap();
    socket.set_recv_buffer_size(128).unwrap();
    let address = socket2::SockAddr::from(SocketAddr::from(([127, 0, 0, 1], port)));
    socket.connect(&address).unwrap();
    socket.set_nonblocking(true).unwrap();
    let std_stream: std::net::TcpStream = socket.into();
    let mut stream = TcpStream::from_std(std_stream).unwrap();

    let mut info = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut byte))
            .await
            .expect("slow client INFO timeout")
            .expect("slow client INFO read");
        info.push(byte[0]);
        if info.ends_with(b"\r\n") {
            break;
        }
    }
    stream
        .write_all(
            b"CONNECT {\"verbose\":false,\"pedantic\":false,\"user\":\"slow\",\"pass\":\"slowpw\",\"name\":\"s69-slow\",\"protocol\":1,\"headers\":true}\r\nSUB slow 1\r\nPING\r\n",
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut byte))
            .await
            .expect("slow client PONG timeout")
            .expect("slow client PONG read");
        response.push(byte[0]);
        if response.ends_with(b"PONG\r\n") {
            break;
        }
    }
    // Stop reading from here. The server write blocks until WriteDeadline
    // expires; max_pending stays comfortably above the queued payload.
    stream
}

async fn s69_wait_slow_consumer(monitor_port: u16) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let value = http_json(monitor_port, "/varz").await;
        if value["slow_consumers"].as_u64() == Some(1) {
            return value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "slow_consumers did not become 1: {value}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn s69_write_deadline_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    let initial_varz = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "initial_varz",
        "write_deadline": initial_varz["write_deadline"],
        "max_pending": initial_varz["max_pending"],
        "slow_consumers": initial_varz["slow_consumers"],
    }));

    let slow_stream = s69_slow_client(tcp_port).await;
    let publisher = s68_connect(tcp_port, "s69-pub").await;
    let payload = Bytes::from(vec![b'x'; 65_536]);
    for _ in 0..256 {
        publisher
            .publish("slow", payload.clone())
            .await
            .expect("publisher publish");
    }
    let flush_ok = publisher.flush().await.is_ok();
    events.push(json!({
        "event": "publisher_flush_ok",
        "flush_ok": flush_ok,
    }));

    let slow_varz = s69_wait_slow_consumer(monitor_port).await;
    events.push(json!({
        "event": "slow_consumer_varz",
        "write_deadline": slow_varz["write_deadline"],
        "slow_consumers": slow_varz["slow_consumers"],
    }));

    let closed = wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&user=slow&subs=1&auth=1",
        &["s69-slow"],
        1,
    )
    .await;
    events.push(json!({
        "event": "closed_slow_record",
        "connz": connz_s68_page_view(&closed),
    }));

    let open_after_slow =
        wait_connz_names_and_total(monitor_port, "/connz?auth=1", &["s69-pub"], 1).await;
    events.push(json!({
        "event": "open_after_slow",
        "connz": connz_s68_page_view(&open_after_slow),
    }));

    let after = s68_connect(tcp_port, "s69-after").await;
    let after_ok = after.flush().await.is_ok();
    events.push(json!({
        "event": "after_slow_connect",
        "outcome": if after_ok { "ok" } else { "flush_error" },
    }));

    drop(publisher);
    drop(after);
    drop(slow_stream);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_deadline_and_slow_consumer_write_deadline_match_reference_nats_server() {
    let zero = ServerConfig {
        addr: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        port: 0,
        http_port: -1,
        write_deadline: Duration::ZERO,
        ..ServerConfig::default()
    };
    let zero_server = Server::start(zero)
        .await
        .expect("write_deadline zero normalizes at startup");
    let zero_varz = http_json(zero_server.monitor_addr().unwrap().port(), "/varz").await;
    assert_eq!(zero_varz["write_deadline"].as_u64(), Some(10_000_000_000));
    zero_server.shutdown().await;

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "write-deadline-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("write_deadline");
    std::fs::create_dir_all(&directory).unwrap();

    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
max_payload: 65536
max_pending: 67108864
write_deadline: "100ms"
authorization {{
  users: [
    {{ user: "slow", password: "slowpw" }}
    {{ user: "pub", password: "pubpw" }}
  ]
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    assert_eq!(candidate_config.write_deadline, Duration::from_millis(100));
    assert_eq!(candidate_config.max_pending, 67_108_864);
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S69 server");
    let candidate_events = s69_write_deadline_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events =
            s69_write_deadline_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate write_deadline behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping write_deadline reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s70_slow_client(port: u16) -> TcpStream {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )
    .unwrap();
    socket.set_recv_buffer_size(128).unwrap();
    let address = socket2::SockAddr::from(SocketAddr::from(([127, 0, 0, 1], port)));
    socket.connect(&address).unwrap();
    socket.set_nonblocking(true).unwrap();
    let std_stream: std::net::TcpStream = socket.into();
    let mut stream = TcpStream::from_std(std_stream).unwrap();

    let mut info = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut byte))
            .await
            .expect("slow client INFO timeout")
            .expect("slow client INFO read");
        info.push(byte[0]);
        if info.ends_with(b"\r\n") {
            break;
        }
    }
    stream
        .write_all(
            b"CONNECT {\"verbose\":false,\"pedantic\":false,\"user\":\"slow\",\"pass\":\"slowpw\",\"name\":\"s70-slow\",\"protocol\":1,\"headers\":true}\r\nSUB slow 1\r\nPING\r\n",
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut byte))
            .await
            .expect("slow client PONG timeout")
            .expect("slow client PONG read");
        response.push(byte[0]);
        if response.ends_with(b"PONG\r\n") {
            break;
        }
    }
    // Stop reading. With retry, the client stays open while a batch makes
    // progress, but eventually a zero-progress flush closes it.
    stream
}

async fn s70_wait_slow_consumer(monitor_port: u16) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let value = http_json(monitor_port, "/varz").await;
        if value["slow_consumers"].as_u64().unwrap_or(0) > 0 {
            return value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "slow_consumers did not become positive: {value}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn s70_write_timeout_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    let initial_varz = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "initial_varz",
        "write_deadline": initial_varz["write_deadline"],
        "write_timeout": initial_varz["write_timeout"],
        "slow_consumers": initial_varz["slow_consumers"],
    }));

    let slow_stream = s70_slow_client(tcp_port).await;
    let publisher = s68_connect(tcp_port, "s70-pub").await;
    let payload = Bytes::from(vec![b'x'; 65_536]);
    for _ in 0..256 {
        publisher
            .publish("slow", payload.clone())
            .await
            .expect("publisher publish");
    }
    let flush_ok = publisher.flush().await.is_ok();
    events.push(json!({
        "event": "publisher_flush_ok",
        "flush_ok": flush_ok,
    }));

    let slow_varz = s70_wait_slow_consumer(monitor_port).await;
    events.push(json!({
        "event": "slow_consumer_varz",
        "write_timeout": slow_varz["write_timeout"],
        "slow_consumers_positive": slow_varz["slow_consumers"]
            .as_u64()
            .unwrap_or(0)
            > 0,
    }));

    let closed = wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&user=slow&subs=1&auth=1",
        &["s70-slow"],
        1,
    )
    .await;
    events.push(json!({
        "event": "closed_slow_record",
        "connz": connz_s68_page_view(&closed),
    }));

    let open_after_slow =
        wait_connz_names_and_total(monitor_port, "/connz?auth=1", &["s70-pub"], 1).await;
    events.push(json!({
        "event": "open_after_slow",
        "connz": connz_s68_page_view(&open_after_slow),
    }));

    let after = s68_connect(tcp_port, "s70-after").await;
    let after_ok = after.flush().await.is_ok();
    events.push(json!({
        "event": "after_slow_connect",
        "outcome": if after_ok { "ok" } else { "flush_error" },
    }));

    drop(publisher);
    drop(after);
    drop(slow_stream);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_timeout_retry_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("write-timeout-differential-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("write_timeout");
    std::fs::create_dir_all(&directory).unwrap();

    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
max_payload: 65536
max_pending: 67108864
write_deadline: "100ms"
write_timeout: "retry"
authorization {{
  users: [
    {{ user: "slow", password: "slowpw" }}
    {{ user: "pub", password: "pubpw" }}
  ]
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    assert_eq!(candidate_config.write_deadline, Duration::from_millis(100));
    assert_eq!(
        candidate_config.write_timeout,
        nats_rs::WriteTimeoutPolicy::Retry
    );
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S70 server");
    let candidate_events = s70_write_timeout_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events =
            s70_write_timeout_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate write_timeout retry behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping write_timeout reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s71_wait_slow_consumers(monitor_port: u16, target: u64) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let value = http_json(monitor_port, "/varz").await;
        if value["slow_consumers"].as_u64() == Some(target) {
            return value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "slow_consumers did not reach {target}: {value}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn s71_closed_page_view(payload: &Value) -> Value {
    let mut connections = payload["connections"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    connections.sort_by(|left, right| {
        left["name"]
            .as_str()
            .unwrap_or_default()
            .cmp(right["name"].as_str().unwrap_or_default())
    });
    json!({
        "num_connections": payload["num_connections"],
        "total": payload["total"],
        "connections": connections
            .iter()
            .map(connz_s68_record_view)
            .collect::<Vec<_>>(),
    })
}

async fn s71_slow_consumer_stats_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    let initial_varz = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "initial_varz",
        "slow_consumers": initial_varz["slow_consumers"],
        "slow_consumer_stats": initial_varz["slow_consumer_stats"],
    }));

    let slow_a = s68_slow_client(tcp_port, "s71-slow-a").await;
    let slow_b = s68_slow_client(tcp_port, "s71-slow-b").await;
    let publisher = s68_connect(tcp_port, "s71-pub").await;
    let payload = Bytes::from(vec![b'x'; 65_536]);
    for _ in 0..256 {
        publisher
            .publish("slow", payload.clone())
            .await
            .expect("publisher publish");
    }
    let flush_ok = publisher.flush().await.is_ok();
    events.push(json!({
        "event": "publisher_flush_ok",
        "flush_ok": flush_ok,
    }));

    let slow_varz = s71_wait_slow_consumers(monitor_port, 2).await;
    events.push(json!({
        "event": "slow_consumer_varz",
        "slow_consumers": slow_varz["slow_consumers"],
        "slow_consumer_stats": slow_varz["slow_consumer_stats"],
    }));

    let closed = wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&user=slow&subs=1&auth=1",
        &["s71-slow-a", "s71-slow-b"],
        2,
    )
    .await;
    events.push(json!({
        "event": "closed_slow_page",
        "connz": s71_closed_page_view(&closed),
    }));

    let open_after_slow =
        wait_connz_names_and_total(monitor_port, "/connz?auth=1", &["s71-pub"], 1).await;
    events.push(json!({
        "event": "open_after_slow",
        "connz": connz_s68_page_view(&open_after_slow),
    }));

    let after = s68_connect(tcp_port, "s71-after").await;
    let after_ok = after.flush().await.is_ok();
    events.push(json!({
        "event": "after_slow_connect",
        "outcome": if after_ok { "ok" } else { "flush_error" },
    }));

    drop(publisher);
    drop(after);
    drop(slow_a);
    drop(slow_b);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_consumer_stats_by_type_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "slow-consumer-stats-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("slow_consumer_stats");
    std::fs::create_dir_all(&directory).unwrap();

    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
max_payload: 65536
max_pending: 65536
authorization {{
  users: [
    {{ user: "slow", password: "slowpw" }}
    {{ user: "pub", password: "pubpw" }}
  ]
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S71 server");
    let candidate_events = s71_slow_consumer_stats_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events =
            s71_slow_consumer_stats_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate slow_consumer_stats behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping slow_consumer_stats reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s72_spawn_rtt_client(
    port: u16,
    name: &str,
    pong_delay: Duration,
) -> tokio::task::JoinHandle<()> {
    let (mut stream, _) = raw_tcp_ready(port).await;
    let connect = format!(
        "CONNECT {{\"verbose\":false,\"pedantic\":false,\"name\":\"{name}\",\"protocol\":1}}\r\n"
    );
    stream.write_all(connect.as_bytes()).await.unwrap();
    tokio::spawn(async move {
        loop {
            let received = read_plain_bytes_until(&mut stream, b"PING\r\n").await;
            if !received.windows(4).any(|window| window == b"PING") {
                break;
            }
            if !pong_delay.is_zero() {
                tokio::time::sleep(pong_delay).await;
            }
            if stream.write_all(b"PONG\r\n").await.is_err() {
                break;
            }
        }
    })
}

fn s72_rtt_flags(payload: &Value) -> Vec<Value> {
    payload["connections"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|connection| {
            connection["name"]
                .as_str()
                .is_some_and(|name| name.starts_with("s72-"))
        })
        .map(|connection| {
            json!({
                "name": connection["name"],
                "rtt_present": connection.get("rtt").is_some(),
                "rtt_nonzero": connection["rtt"]
                    .as_str()
                    .is_some_and(|rtt| rtt != "0s"),
            })
        })
        .collect()
}

async fn s72_wait_rtt_order(monitor_port: u16, path: &str, expected_names: &[&str]) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        let value = http_json(monitor_port, path).await;
        let names: Vec<&str> = value["connections"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|connection| connection["name"].as_str())
            .filter(|name| name.starts_with("s72-"))
            .collect();
        let rtt_measured = value["connections"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|connection| {
                connection["name"]
                    .as_str()
                    .is_some_and(|name| name.starts_with("s72-"))
            })
            .all(|connection| connection["rtt"].as_str().is_some_and(|rtt| rtt != "0s"));
        if names == expected_names && rtt_measured {
            return value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "connz {path} did not reach RTT order {expected_names:?}: {value}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn s72_rtt_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    let initial = http_json(monitor_port, "/connz?auth=1").await;
    events.push(json!({
        "event": "initial_connz",
        "connections": s72_rtt_flags(&initial),
    }));

    let fast = s72_spawn_rtt_client(tcp_port, "s72-fast", Duration::ZERO).await;
    let slow = s72_spawn_rtt_client(tcp_port, "s72-slow", Duration::from_millis(120)).await;
    // First server PING is 200-240ms after CONNECT; the slow PONG adds 120ms.
    // Wait for at least two PING/PONG rounds so the initial connect RTT has
    // been replaced by the measured slow RTT.
    tokio::time::sleep(Duration::from_millis(800)).await;
    let sorted = s72_wait_rtt_order(
        monitor_port,
        "/connz?auth=1&sort=rtt",
        &["s72-slow", "s72-fast"],
    )
    .await;
    events.push(json!({
        "event": "rtt_sorted_open",
        "connections": s72_rtt_flags(&sorted),
    }));

    let cid_order = http_json(monitor_port, "/connz?auth=1&sort=cid").await;
    events.push(json!({
        "event": "cid_order_open",
        "connections": s72_rtt_flags(&cid_order),
    }));

    fast.abort();
    slow.abort();
    let _ = fast.await;
    let _ = slow.await;
    let closed = s72_wait_rtt_order(
        monitor_port,
        "/connz?state=closed&auth=1&sort=rtt",
        &["s72-slow", "s72-fast"],
    )
    .await;
    events.push(json!({
        "event": "closed_rtt_sorted",
        "connections": s72_rtt_flags(&closed),
    }));
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connz_rtt_and_scalar_sort_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("connz-rtt-differential-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("connz_rtt");
    std::fs::create_dir_all(&directory).unwrap();

    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
ping_interval: "200ms"
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S72 server");
    let candidate_events = s72_rtt_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events = s72_rtt_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate Connz RTT behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping Connz RTT reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s73_tls_client(
    port: u16,
    name: &str,
    root: &Path,
    certificate: &Path,
    key: &Path,
    tls_first: bool,
) -> async_nats::Client {
    let mut options = async_nats::ConnectOptions::new()
        .name(name)
        .add_root_certificates(root.to_path_buf())
        .add_client_certificate(certificate.to_path_buf(), key.to_path_buf());
    if tls_first {
        options = options.tls_first();
    }
    options
        .connect(format!("tls://localhost:{port}"))
        .await
        .unwrap_or_else(|error| panic!("S73 TLS client {name} connects: {error}"))
}

fn s73_connz_view(payload: &Value) -> Vec<Value> {
    let mut connections: Vec<&Value> = payload["connections"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|connection| {
            connection["name"]
                .as_str()
                .is_some_and(|name| name.starts_with("s73-"))
        })
        .collect();
    connections.sort_by(|left, right| {
        left["name"]
            .as_str()
            .unwrap_or_default()
            .cmp(right["name"].as_str().unwrap_or_default())
    });
    connections
        .into_iter()
        .map(|connection| {
            json!({
                "name": connection["name"],
                "tls_version": connection.get("tls_version").cloned().unwrap_or(Value::Null),
                "tls_cipher_suite": connection
                    .get("tls_cipher_suite")
                    .cloned()
                    .unwrap_or(Value::Null),
                "tls_first": connection
                    .get("tls_first")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                "tls_peer_certs": connection
                    .get("tls_peer_certs")
                    .cloned()
                    .unwrap_or(Value::Null),
            })
        })
        .collect()
}

async fn s73_wait_closed_connz(monitor_port: u16) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let value = http_json(monitor_port, "/connz?state=closed&auth=1&sort=cid").await;
        let names = s73_connz_view(&value);
        if names.len() == 3 {
            return value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "S73 closed connz did not contain three clients: {value}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn s73_tls_connz_scenario(tcp_port: u16, monitor_port: u16, pki: &TlsMapPki) -> Vec<Value> {
    let normal = s73_tls_client(
        tcp_port,
        "s73-normal",
        &pki.ca,
        &pki.alice_cert,
        &pki.alice_key,
        false,
    )
    .await;
    let tls_first = s73_tls_client(
        tcp_port,
        "s73-first",
        &pki.ca,
        &pki.bob_cert,
        &pki.bob_key,
        true,
    )
    .await;
    let plain = async_nats::ConnectOptions::new()
        .name("s73-plain")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("S73 plaintext client connects after handshake_first fallback");
    normal.flush().await.unwrap();
    tls_first.flush().await.unwrap();
    plain.flush().await.unwrap();

    let _ = wait_connz_names_and_total(
        monitor_port,
        "/connz?auth=0&sort=cid",
        &["s73-normal", "s73-first", "s73-plain"],
        3,
    )
    .await;
    let mut events = Vec::new();
    let no_auth = http_json(monitor_port, "/connz?auth=0&sort=cid").await;
    events.push(json!({
        "event": "connz_no_auth",
        "connections": s73_connz_view(&no_auth),
    }));
    let auth = http_json(monitor_port, "/connz?auth=1&sort=cid").await;
    events.push(json!({
        "event": "connz_auth",
        "connections": s73_connz_view(&auth),
    }));

    drop(normal);
    drop(tls_first);
    drop(plain);
    let closed = s73_wait_closed_connz(monitor_port).await;
    events.push(json!({
        "event": "closed_connz_auth",
        "connections": s73_connz_view(&closed),
    }));
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connz_tls_fields_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "connz-tls-fields-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("connz_tls");
    std::fs::create_dir_all(&directory).unwrap();
    let pki = write_tls_map_pki(&directory);
    let config_path = |path: &Path| path.to_string_lossy().replace('\\', "/");
    let ca_text = config_path(&pki.ca);
    let server_cert_text = config_path(&pki.server_cert);
    let server_key_text = config_path(&pki.server_key);
    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
allow_non_tls: true
tls {{
  cert_file: "{server_cert_text}"
  key_file: "{server_key_text}"
  ca_file: "{ca_text}"
  verify: "optional"
  handshake_first: auto
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S73 server");
    let candidate_events = s73_tls_connz_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
        &pki,
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events =
            s73_tls_connz_scenario(reference_tcp_port, reference_monitor_port, &pki).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate Connz TLS metadata differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping Connz TLS reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

/// Upstream TLS-map auth uses `cert.Subject.ToRDNSequence().String()`, which
/// excludes non-standard attributes, while `/connz` peer certs use
/// `Subject.String()` and include them after the standard fields.
const S74_COMPLEX_MAP_SUBJECT: &str = "SERIALNUMBER=SN-123,CN=alice-complex,OU=Unit,O=NATS\\, \\\"Org\\\" \\+ A\\\\B \\<x\\> \\; #tag\\ ,POSTALCODE=12345,STREET=Main Street,L=City,ST=State,C=US";

async fn s74_tls_client(
    port: u16,
    name: &str,
    root: &Path,
    certificate: Option<(&Path, &Path)>,
) -> async_nats::Client {
    let mut options = async_nats::ConnectOptions::new()
        .name(name)
        .add_root_certificates(root.to_path_buf());
    if let Some((certificate, key)) = certificate {
        options = options.add_client_certificate(certificate.to_path_buf(), key.to_path_buf());
    }
    options
        .connect(format!("tls://localhost:{port}"))
        .await
        .unwrap_or_else(|error| panic!("S74 TLS client {name} connects: {error}"))
}

fn s74_connz_view(payload: &Value) -> Vec<Value> {
    let mut connections: Vec<&Value> = payload["connections"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|connection| {
            connection["name"]
                .as_str()
                .is_some_and(|name| name.starts_with("s74-"))
        })
        .collect();
    connections.sort_by(|left, right| {
        left["name"]
            .as_str()
            .unwrap_or_default()
            .cmp(right["name"].as_str().unwrap_or_default())
    });
    connections
        .into_iter()
        .map(|connection| {
            json!({
                "name": connection["name"],
                "tls_version": connection.get("tls_version").cloned().unwrap_or(Value::Null),
                "tls_cipher_suite": connection
                    .get("tls_cipher_suite")
                    .cloned()
                    .unwrap_or(Value::Null),
                "tls_peer_certs": connection
                    .get("tls_peer_certs")
                    .cloned()
                    .unwrap_or(Value::Null),
                "authorized_user": connection
                    .get("authorized_user")
                    .cloned()
                    .unwrap_or(Value::Null),
            })
        })
        .collect()
}

async fn s74_subject_scenario(tcp_port: u16, monitor_port: u16, pki: &TlsMapPki) -> Vec<Value> {
    let complex = s74_tls_client(
        tcp_port,
        "s74-complex",
        &pki.ca,
        Some((&pki.complex_cert, &pki.complex_key)),
    )
    .await;
    let alice = s74_tls_client(
        tcp_port,
        "s74-alice",
        &pki.ca,
        Some((&pki.alice_cert, &pki.alice_key)),
    )
    .await;
    complex.flush().await.unwrap();
    alice.flush().await.unwrap();

    let _ = wait_connz_names_and_total(
        monitor_port,
        "/connz?auth=0&sort=cid",
        &["s74-alice", "s74-complex"],
        2,
    )
    .await;
    let no_auth = http_json(monitor_port, "/connz?auth=0&sort=cid").await;
    let auth = http_json(monitor_port, "/connz?auth=1&sort=cid").await;
    vec![
        json!({
            "event": "connz_auth_0",
            "connections": s74_connz_view(&no_auth),
        }),
        json!({
            "event": "connz_auth_1",
            "connections": s74_connz_view(&auth),
        }),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connz_tls_peer_subject_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "connz-tls-subject-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("connz_tls_subject");
    std::fs::create_dir_all(&directory).unwrap();
    let pki = write_tls_map_pki(&directory);
    let config_path = |path: &Path| path.to_string_lossy().replace('\\', "/");
    let ca_text = config_path(&pki.ca);
    let server_cert_text = config_path(&pki.server_cert);
    let server_key_text = config_path(&pki.server_key);
    let complex_user = serde_json::to_string(S74_COMPLEX_MAP_SUBJECT).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
tls {{
  cert_file: "{server_cert_text}"
  key_file: "{server_key_text}"
  ca_file: "{ca_text}"
  verify_and_map: true
}}
authorization {{
  users: [
    {{ user: {complex_user}, allowed_connection_types: ["STANDARD"] }}
    {{ user: "alice@example.com", allowed_connection_types: ["STANDARD"] }}
  ]
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    assert!(
        candidate_config
            .users
            .iter()
            .any(|user| user.username == S74_COMPLEX_MAP_SUBJECT),
        "S74 complex subject user was not parsed intact: {:?}",
        candidate_config
            .users
            .iter()
            .map(|user| &user.username)
            .collect::<Vec<_>>()
    );
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S74 server");
    let candidate_events = s74_subject_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
        &pki,
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events =
            s74_subject_scenario(reference_tcp_port, reference_monitor_port, &pki).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate Connz TLS peer subject differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping Connz TLS subject diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

fn s75_open_view(payload: &Value, max_pending: u64) -> Value {
    let mut connections: Vec<&Value> = payload["connections"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|connection| {
            connection["name"]
                .as_str()
                .is_some_and(|name| name.starts_with("s75-"))
        })
        .collect();
    connections.sort_by(|left, right| {
        left["name"]
            .as_str()
            .unwrap_or_default()
            .cmp(right["name"].as_str().unwrap_or_default())
    });
    json!({
        "connections": connections
            .into_iter()
            .map(|connection| {
                let stalls = connection
                    .get("stalls")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let pending = connection
                    .get("pending_bytes")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                json!({
                    "name": connection["name"],
                    "stalls_positive": stalls > 0,
                    "pending_above_75_percent": pending > max_pending / 4 * 3,
                })
            })
            .collect::<Vec<_>>(),
    })
}

fn s75_closed_view(payload: &Value) -> Vec<Value> {
    let mut connections: Vec<&Value> = payload["connections"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|connection| {
            connection["name"]
                .as_str()
                .is_some_and(|name| name.starts_with("s75-"))
        })
        .collect();
    connections.sort_by(|left, right| {
        left["name"]
            .as_str()
            .unwrap_or_default()
            .cmp(right["name"].as_str().unwrap_or_default())
    });
    connections
        .into_iter()
        .map(|connection| {
            json!({
                "name": connection["name"],
                "stalls_positive": connection
                    .get("stalls")
                    .and_then(Value::as_u64)
                    .unwrap_or(0)
                    > 0,
            })
        })
        .collect()
}

async fn s75_wait_stalls(monitor_port: u16) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let value = http_json(monitor_port, "/varz").await;
        if value["stalled_clients"].as_u64().unwrap_or(0) > 0 {
            return value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "stalled_clients did not become positive: {value}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn s78_slow_queue_client(port: u16, name: &str) -> TcpStream {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )
    .unwrap();
    socket.set_recv_buffer_size(128).unwrap();
    let address = socket2::SockAddr::from(SocketAddr::from(([127, 0, 0, 1], port)));
    socket.connect(&address).unwrap();
    socket.set_nonblocking(true).unwrap();
    let std_stream: std::net::TcpStream = socket.into();
    let mut stream = TcpStream::from_std(std_stream).unwrap();
    let mut info = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut byte))
            .await
            .expect("S78 slow client INFO timeout")
            .expect("S78 slow client INFO read");
        info.push(byte[0]);
        if info.ends_with(b"\r\n") {
            break;
        }
    }
    let connect = format!(
        "CONNECT {{\"verbose\":false,\"pedantic\":false,\"user\":\"slow\",\"pass\":\"slowpw\",\"name\":\"{name}\",\"protocol\":1,\"headers\":true}}\r\nSUB slow workers 1\r\nPING\r\n"
    );
    stream.write_all(connect.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut byte))
            .await
            .expect("S78 slow client PONG timeout")
            .expect("S78 slow client PONG read");
        response.push(byte[0]);
        if response.ends_with(b"PONG\r\n") {
            break;
        }
    }
    stream
}

async fn s75_stall_gate_scenario(
    tcp_port: u16,
    monitor_port: u16,
    expect_stalls: bool,
    queue_group: bool,
) -> Vec<Value> {
    const MAX_PENDING: u64 = 67_108_864;
    let mut events = Vec::new();
    let initial = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "initial_varz",
        "stalled_clients_positive": initial
            .get("stalled_clients")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            > 0,
        "slow_consumers": initial["slow_consumers"],
    }));

    let slow = if queue_group {
        s78_slow_queue_client(tcp_port, "s75-slow").await
    } else {
        s68_slow_client(tcp_port, "s75-slow").await
    };
    let publisher = s68_connect(tcp_port, "s75-pub").await;
    let payload = Bytes::from(vec![b'x'; 65_536]);
    for _ in 0..880 {
        publisher
            .publish("slow", payload.clone())
            .await
            .expect("S75 publisher publish");
    }
    let flush_ok = publisher.flush().await.is_ok();
    let varz = if expect_stalls {
        s75_wait_stalls(monitor_port).await
    } else {
        http_json(monitor_port, "/varz").await
    };
    let open = wait_connz_names_and_total(
        monitor_port,
        "/connz?auth=1&sort=cid",
        &["s75-pub", "s75-slow"],
        2,
    )
    .await;
    let mut open_view = s75_open_view(&open, MAX_PENDING);
    if !expect_stalls {
        // With no_fast_producer_stall the outbound pending bytes oscillate
        // around the 75% gate threshold (accept -> gate opens -> drops ->
        // writer drains below -> gate closes). The instantaneous threshold
        // boolean is timing-dependent, so the S76 differential normalizes it
        // and keeps the deterministic zero stalls/stalled_clients assertions.
        if let Some(connections) = open_view["connections"].as_array_mut() {
            for connection in connections {
                connection["pending_above_75_percent"] = Value::Null;
            }
        }
    }
    events.push(json!({
        "event": "after_publish",
        "flush_ok": flush_ok,
        "stalled_clients_positive": varz
            .get("stalled_clients")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            > 0,
        "slow_consumers": varz["slow_consumers"],
        "open_connz": open_view,
    }));

    drop(slow);
    let closed = wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&user=slow&auth=1",
        &["s75-slow"],
        1,
    )
    .await;
    events.push(json!({
        "event": "closed_slow",
        "connections": s75_closed_view(&closed),
    }));
    drop(publisher);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fast_producer_stall_gate_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("stall-gate-differential-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("stall_gate");
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
max_payload: 65536
max_pending: 67108864
write_deadline: "60s"
authorization {{
  users: [
    {{ user: "slow", password: "slowpw" }}
    {{ user: "pub", password: "pubpw" }}
  ]
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S75 server");
    let candidate_events = s75_stall_gate_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
        true,
        false,
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events =
            s75_stall_gate_scenario(reference_tcp_port, reference_monitor_port, true, false).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate fast-producer stall gate differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping stall-gate reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_fast_producer_stall_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "no-fast-producer-stall-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("no_fast_stall");
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
max_payload: 65536
max_pending: 67108864
write_deadline: "60s"
no_fast_producer_stall: true
authorization {{
  users: [
    {{ user: "slow", password: "slowpw" }}
    {{ user: "pub", password: "pubpw" }}
  ]
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    assert!(candidate_config.no_fast_producer_stall);
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S76 server");
    let candidate_events = s75_stall_gate_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
        false,
        false,
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events =
            s75_stall_gate_scenario(reference_tcp_port, reference_monitor_port, false, false).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate no_fast_producer_stall behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping no_fast_producer_stall diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s77_stale_client(port: u16, name: &str) -> TcpStream {
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .expect("S77 raw TCP client connects");
    let mut info = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        tokio::time::timeout(Duration::from_secs(3), stream.read_exact(&mut byte))
            .await
            .expect("S77 INFO timeout")
            .expect("S77 INFO read");
        info.push(byte[0]);
        if info.ends_with(b"\r\n") {
            break;
        }
    }
    let connect = format!(
        "CONNECT {{\"verbose\":false,\"pedantic\":false,\"user\":\"s77\",\"pass\":\"s77pw\",\"name\":\"{name}\"}}\r\n"
    );
    stream.write_all(connect.as_bytes()).await.unwrap();
    // Never answer server PINGs; max_pings_out=2 must close this connection
    // as Stale Connection after the third due ping.
    stream
}

fn s77_closed_view(payload: &Value) -> Vec<Value> {
    let mut connections: Vec<&Value> = payload["connections"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|connection| {
            connection["name"]
                .as_str()
                .is_some_and(|name| name.starts_with("s77-"))
        })
        .collect();
    connections.sort_by(|left, right| {
        left["name"]
            .as_str()
            .unwrap_or_default()
            .cmp(right["name"].as_str().unwrap_or_default())
    });
    connections
        .into_iter()
        .map(|connection| {
            json!({
                "name": connection["name"],
                "reason": connection.get("reason").cloned().unwrap_or(Value::Null),
            })
        })
        .collect()
}

async fn s77_stale_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    let initial = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "initial_varz",
        "stale_connections": initial["stale_connections"],
        "stale_connection_stats": initial["stale_connection_stats"],
    }));

    let stale = s77_stale_client(tcp_port, "s77-stale").await;
    let closed = wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&user=s77&auth=1",
        &["s77-stale"],
        1,
    )
    .await;
    let after = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "stale_closed",
        "stale_connections": after["stale_connections"],
        "stale_connection_stats": after["stale_connection_stats"],
        "connections": s77_closed_view(&closed),
    }));
    drop(stale);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_connection_stats_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "stale-connection-stats-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("stale_stats");
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
ping_interval: "100ms"
ping_max: 2
authorization {{ users: [ {{ user: "s77", password: "s77pw" }} ] }}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S77 server");
    let candidate_events = s77_stale_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events = s77_stale_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate stale-connection statistics differ from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping stale-connection reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_group_stall_gate_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "queue-stall-gate-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("queue_stall");
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
max_payload: 65536
max_pending: 67108864
write_deadline: "60s"
authorization {{
  users: [
    {{ user: "slow", password: "slowpw" }}
    {{ user: "pub", password: "pubpw" }}
  ]
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S78 server");
    let candidate_events = s75_stall_gate_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
        true,
        true,
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events =
            s75_stall_gate_scenario(reference_tcp_port, reference_monitor_port, true, true).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate queue-group stall gate differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping queue-group stall reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s79_connect(port: u16, name: &str, user: &str, password: &str) -> async_nats::Client {
    async_nats::ConnectOptions::new()
        .name(name)
        .user_and_password(user.into(), password.into())
        .connect(format!("nats://127.0.0.1:{port}"))
        .await
        .expect("official async-nats S79 client connects")
}

fn s79_connz_page_view(payload: &Value) -> Value {
    let mut connections = payload["connections"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    connections.sort_by(|left, right| {
        left["name"]
            .as_str()
            .unwrap_or_default()
            .cmp(right["name"].as_str().unwrap_or_default())
    });
    json!({
        "num_connections": payload["num_connections"],
        "total": payload["total"],
        "connections": connections
            .iter()
            .map(|connection| {
                json!({
                    "name": connection["name"],
                    "kind": connection["kind"],
                    "type": connection["type"],
                    "authorized_user": connection.get("authorized_user").cloned().unwrap_or(Value::Null),
                    "authorized_user_present": connection.get("authorized_user").is_some(),
                    "account": connection.get("account").cloned().unwrap_or(Value::Null),
                    "account_present": connection.get("account").is_some(),
                    "name_tag": connection.get("name_tag").cloned().unwrap_or(Value::Null),
                    "name_tag_present": connection.get("name_tag").is_some(),
                    "issuer_key": connection.get("issuer_key").cloned().unwrap_or(Value::Null),
                    "issuer_key_present": connection.get("issuer_key").is_some(),
                    "tags": connection.get("tags").cloned().unwrap_or(Value::Null),
                    "tags_present": connection.get("tags").is_some(),
                    "jwt": connection.get("jwt").cloned().unwrap_or(Value::Null),
                    "jwt_present": connection.get("jwt").is_some(),
                    "mqtt_client": connection.get("mqtt_client").cloned().unwrap_or(Value::Null),
                    "mqtt_client_present": connection.get("mqtt_client").is_some(),
                    "subscriptions": connection["subscriptions"],
                    "subscriptions_list": connection.get("subscriptions_list").cloned().unwrap_or(Value::Null),
                })
            })
            .collect::<Vec<_>>(),
    })
}

async fn s79_wait_open_connz(monitor_port: u16) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let payload = http_json(monitor_port, "/connz?auth=1&subs=1&sort=cid").await;
        let connections = payload["connections"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let complete = connections.len() == 2
            && connections.iter().all(|connection| {
                connection["subscriptions_list"]
                    .as_array()
                    .is_some_and(|subscriptions| !subscriptions.is_empty())
            });
        if complete {
            return payload;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "S79 open connz did not reach two subscribed clients: {payload}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn s79_connz_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    let client_a = s79_connect(tcp_port, "s79-a", "s79a", "s79apw").await;
    let client_b = s79_connect(tcp_port, "s79-b", "s79b", "s79bpw").await;
    let _sub_a = client_a.subscribe("s79.>").await.unwrap();
    let mut sub_b = Some(client_b.subscribe("s79.b").await.unwrap());
    client_a.flush().await.unwrap();
    client_b.flush().await.unwrap();
    let open = s79_wait_open_connz(monitor_port).await;
    events.push(json!({
        "event": "open_auth",
        "connz": s79_connz_page_view(&open),
    }));

    let mqtt_missing = http_json(
        monitor_port,
        "/connz?auth=1&subs=1&sort=cid&mqtt_client=s79-no-such",
    )
    .await;
    events.push(json!({
        "event": "open_mqtt_missing",
        "connz": s79_connz_page_view(&mqtt_missing),
    }));
    let mqtt_empty = http_json(monitor_port, "/connz?auth=1&subs=1&sort=cid&mqtt_client=").await;
    events.push(json!({
        "event": "open_mqtt_empty",
        "connz": s79_connz_page_view(&mqtt_empty),
    }));
    let no_auth = http_json(monitor_port, "/connz?subs=1&sort=cid").await;
    events.push(json!({
        "event": "open_no_auth",
        "connz": s79_connz_page_view(&no_auth),
    }));
    let account = http_json(monitor_port, "/connz?auth=1&subs=1&sort=cid&acc=$G").await;
    events.push(json!({
        "event": "open_account_filter",
        "connz": s79_connz_page_view(&account),
    }));
    let user = http_json(monitor_port, "/connz?auth=1&subs=1&sort=cid&user=s79b").await;
    events.push(json!({
        "event": "open_user_filter",
        "connz": s79_connz_page_view(&user),
    }));
    // Upstream HandleConnz does not parse `filter_subject`; it is only a
    // programmatic ConnzOptions field. The HTTP query must not filter here.
    let filter_subject_ignored = http_json(
        monitor_port,
        "/connz?auth=1&subs=1&sort=cid&acc=$G&filter_subject=s79.no.match",
    )
    .await;
    events.push(json!({
        "event": "open_filter_subject_ignored",
        "connz": s79_connz_page_view(&filter_subject_ignored),
    }));

    drop(sub_b.take());
    drop(client_b);
    wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&user=s79b&auth=1",
        &["s79-b"],
        1,
    )
    .await;
    let closed_auth = http_json(
        monitor_port,
        "/connz?state=closed&user=s79b&auth=1&subs=1&sort=cid",
    )
    .await;
    events.push(json!({
        "event": "closed_auth",
        "connz": s79_connz_page_view(&closed_auth),
    }));
    let closed_mqtt_missing = http_json(
        monitor_port,
        "/connz?state=closed&user=s79b&auth=1&mqtt_client=s79-no-such",
    )
    .await;
    events.push(json!({
        "event": "closed_mqtt_missing",
        "connz": s79_connz_page_view(&closed_mqtt_missing),
    }));

    drop(_sub_a);
    drop(client_a);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connz_auth_metadata_and_mqtt_filter_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "connz-auth-metadata-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("connz_auth");
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
authorization {{
  users: [
    {{ user: "s79a", password: "s79apw" }}
    {{ user: "s79b", password: "s79bpw" }}
  ]
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S79 server");
    let candidate_events = s79_connz_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events = s79_connz_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate connz auth metadata/mqtt filter differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping connz auth metadata reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

fn s81_varz_static_view(value: &Value) -> Value {
    json!({
        "version": value["version"],
        "proto": value["proto"],
        "git_commit": value["git_commit"],
        "go": value["go"],
        "cluster": value["cluster"],
        "gateway": value["gateway"],
        "leaf": value["leaf"],
        "mqtt": value["mqtt"],
        "jetstream": value["jetstream"],
        "feature_flags": value["feature_flags"],
        "key_algorithms": value["key_algorithms"],
        "system_account": value["system_account"],
        "disk_io_wait_stats": value["disk_io_wait_stats"],
        "auth_timeout": value["auth_timeout"],
        "tls_timeout": value["tls_timeout"],
        "cpu_is_number": value["cpu"].is_number(),
        "max_payload": value["max_payload"],
        "max_control_line": value["max_control_line"],
    })
}

async fn s81_wait_one_connection(monitor_port: u16) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let varz = http_json(monitor_port, "/varz").await;
        if varz["connections"].as_u64() == Some(1) {
            return varz;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "S81 varz did not report one connection: {varz}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn s81_varz_static_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let initial = http_json(monitor_port, "/varz").await;
    let mut events = vec![json!({
        "event": "initial_static_varz",
        "varz": s81_varz_static_view(&initial),
    })];
    let client = async_nats::ConnectOptions::new()
        .name("s81-varz")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S81 client connects");
    let after = s81_wait_one_connection(monitor_port).await;
    events.push(json!({
        "event": "static_varz_with_client",
        "connections": after["connections"],
        "varz": s81_varz_static_view(&after),
    }));
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn varz_static_metadata_and_disabled_subsystems_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("varz-static-differential-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("varz_static");
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
max_payload: 1048576
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S81 varz server");
    let candidate_events = s81_varz_static_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events =
            s81_varz_static_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate static varz projection differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping static varz reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s82_config_digest_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let initial = http_json(monitor_port, "/varz").await;
    let mut events = vec![json!({
        "event": "config_digest_initial",
        "config_digest": initial["config_digest"],
    })];
    let client = async_nats::ConnectOptions::new()
        .name("s82-digest")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S82 client connects");
    let after = s81_wait_one_connection(monitor_port).await;
    events.push(json!({
        "event": "config_digest_with_client",
        "connections": after["connections"],
        "config_digest": after["config_digest"],
    }));
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn varz_config_digest_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "varz-config-digest-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("varz_config_digest");
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = || {
        r#"# S82 config digest canonical JSON test
Host: "127.0.0.1"
max_payload: 1048576
server_name: "s82-<&>"
write_deadline: "10s"
"#
        .to_owned()
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(&candidate_config_path, config_template()).unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    candidate_config.port = candidate_tcp_port;
    candidate_config.http_port = i64::from(candidate_monitor_port);
    assert!(candidate_config.config_digest.starts_with("sha256:"));
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S82 digest server");
    let candidate_events = s82_config_digest_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(&reference_config_path, config_template()).unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .arg("-p")
            .arg(reference_tcp_port.to_string())
            .arg("-m")
            .arg(reference_monitor_port.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events =
            s82_config_digest_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate config_digest differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping config_digest reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s83_feature_flags_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let initial = http_json(monitor_port, "/varz").await;
    let mut events = vec![json!({
        "event": "feature_flags_initial",
        "feature_flags": initial["feature_flags"],
    })];
    let client = async_nats::ConnectOptions::new()
        .name("s83-flags")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S83 client connects");
    let after = s81_wait_one_connection(monitor_port).await;
    events.push(json!({
        "event": "feature_flags_with_client",
        "connections": after["connections"],
        "feature_flags": after["feature_flags"],
    }));
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn varz_feature_flags_config_override_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "varz-feature-flags-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("varz_feature_flags");
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
feature_flags {{
  js_ack_fc_v2: true
  js_api_reply_v2: true
  js_raft_delete_range: false
  js_snapshot_sources: true
  unknown_flag: true
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let mut candidate_config = ServerConfig::default();
    candidate_config
        .load_config_file(&candidate_config_path)
        .unwrap();
    assert_eq!(
        candidate_config.feature_flags.get("js_ack_fc_v2"),
        Some(&true)
    );
    assert_eq!(
        candidate_config.feature_flags.get("js_raft_delete_range"),
        Some(&false)
    );
    assert_eq!(
        candidate_config.feature_flags.get("unknown_flag"),
        Some(&true)
    );
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S83 feature flags server");
    let candidate_events = s83_feature_flags_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        reference_events =
            s83_feature_flags_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate feature_flags merge differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping feature flags reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

struct S84ChildGuard {
    child: Child,
}

impl Drop for S84ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn s84_feature_flag_log_lines(stderr: &str) -> Vec<String> {
    stderr
        .lines()
        .filter_map(|line| {
            ["Feature flags:", "Configured:", "Unsupported:"]
                .iter()
                .find_map(|marker| line.find(marker).map(|start| line[start..].to_owned()))
        })
        .collect()
}

async fn s84_run_log_server(
    binary: &Path,
    config_path: &Path,
    stderr_path: &Path,
    tcp_port: u16,
    monitor_port: u16,
) -> Vec<String> {
    let stderr = std::fs::File::create(stderr_path).unwrap();
    let child = Command::new(binary)
        .arg("-c")
        .arg(config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr))
        .spawn()
        .unwrap_or_else(|error| panic!("spawn {}: {error}", binary.display()));
    let mut guard = S84ChildGuard { child };
    wait_for_port(tcp_port, Some(&mut guard.child)).await;
    wait_for_port(monitor_port, Some(&mut guard.child)).await;
    let _ = guard.child.kill();
    let _ = guard.child.wait();
    let log = std::fs::read_to_string(stderr_path).unwrap_or_default();
    s84_feature_flag_log_lines(&log)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn feature_flags_startup_log_matches_reference_nats_server() {
    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let candidate = std::env::var_os("NATS_RS_CANDIDATE_BIN");
    let (Some(reference), Some(candidate)) = (reference, candidate) else {
        eprintln!(
            "NATS_RS_REFERENCE_BIN/NATS_RS_CANDIDATE_BIN is not set; skipping feature flags startup log differential"
        );
        return;
    };
    let reference = PathBuf::from(reference);
    let candidate = PathBuf::from(candidate);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );
    assert!(
        candidate.is_file(),
        "missing candidate binary {candidate:?}"
    );

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "feature-flags-startup-log-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("feature_flags_startup");
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
feature_flags {{
  js_ack_fc_v2: true
  js_api_reply_v2: true
  js_raft_delete_range: false
  js_snapshot_sources: true
  unknown_flag: true
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    let candidate_stderr_path = directory.join("candidate.err");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let candidate_lines = s84_run_log_server(
        &candidate,
        &candidate_config_path,
        &candidate_stderr_path,
        candidate_tcp_port,
        candidate_monitor_port,
    )
    .await;
    let expected = vec![
        "Feature flags:",
        "Configured:    js_ack_fc_v2 (opt-in), js_api_reply_v2 (opt-in), js_raft_delete_range (opt-out), js_snapshot_sources (opt-in)",
        "Unsupported:   unknown_flag",
    ];
    assert_eq!(
        candidate_lines, expected,
        "candidate feature flags startup log mismatch"
    );
    let candidate_events = vec![json!({
        "event": "feature_flag_startup_log",
        "lines": candidate_lines,
    })];

    let reference_tcp_port = free_port();
    let reference_monitor_port = free_port();
    let reference_config_path = directory.join("reference.conf");
    let reference_stderr_path = directory.join("reference.err");
    std::fs::write(
        &reference_config_path,
        config_template(reference_tcp_port, reference_monitor_port),
    )
    .unwrap();
    let reference_lines = s84_run_log_server(
        &reference,
        &reference_config_path,
        &reference_stderr_path,
        reference_tcp_port,
        reference_monitor_port,
    )
    .await;
    let reference_events = vec![json!({
        "event": "feature_flag_startup_log",
        "lines": reference_lines,
    })];
    assert_eq!(
        candidate_events, reference_events,
        "candidate feature flags startup log differs from nats-server v2.15.4"
    );
    let _ = std::fs::remove_dir_all(&root);
}

fn s85_jetstream_varz_view(jetstream: &Value) -> Value {
    let mut normalized = jetstream.clone();
    let config = normalized
        .get_mut("config")
        .and_then(Value::as_object_mut)
        .expect("S85 /varz.jetstream.config object");
    let store_dir = config
        .get("store_dir")
        .and_then(Value::as_str)
        .expect("S85 /varz.jetstream.config.store_dir string")
        .to_owned();
    let store_dir_ok = store_dir.ends_with("\\jetstream") || store_dir.ends_with("/jetstream");
    config.insert("store_dir".to_owned(), json!("<store_dir>"));
    json!({
        "store_dir_ok": store_dir_ok,
        "jetstream": normalized,
    })
}

async fn s85_jetstream_varz_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let initial = http_json(monitor_port, "/varz").await;
    let mut events = vec![json!({
        "event": "jetstream_varz_initial",
        "connections": initial["connections"],
        "view": s85_jetstream_varz_view(&initial["jetstream"]),
    })];
    let client = async_nats::ConnectOptions::new()
        .name("s85-jetstream-varz")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S85 client connects");
    let after = s81_wait_one_connection(monitor_port).await;
    events.push(json!({
        "event": "jetstream_varz_with_client",
        "connections": after["connections"],
        "view": s85_jetstream_varz_view(&after["jetstream"]),
    }));
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn varz_jetstream_projection_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "varz-jetstream-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("varz_jetstream");
    let candidate_store = directory.join("candidate-store");
    let reference_store = directory.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
jetstream {{
  store_dir: "{store_dir}"
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    // nats-rs currently accepts JetStream enablement/store_dir through the
    // library/CLI rather than the `jetstream { ... }` file-map subset. The
    // official process below loads the equivalent map from a config file.
    let candidate_config = ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: candidate_tcp_port,
        http_port: i64::from(candidate_monitor_port),
        jetstream: true,
        store_dir: Some(candidate_store.clone()),
        ..ServerConfig::default()
    };
    let candidate = Server::start(candidate_config)
        .await
        .expect("start candidate S85 JetStream varz server");
    let candidate_events = s85_jetstream_varz_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;
    let initial_view = &candidate_events[0]["view"];
    assert_eq!(initial_view["store_dir_ok"], json!(true));
    let jetstream = &initial_view["jetstream"];
    assert_eq!(
        jetstream["config"]["max_storage"],
        json!(1_099_511_627_776u64)
    );
    assert_eq!(
        jetstream["config"]["sync_interval"],
        json!(120_000_000_000u64)
    );
    assert_eq!(jetstream["config"]["strict"], json!(true));
    assert!(
        jetstream["config"]["max_memory"]
            .as_u64()
            .is_some_and(|bytes| bytes > 0),
        "candidate max_memory must be a positive byte count: {jetstream}"
    );
    assert_eq!(
        jetstream["stats"],
        json!({
            "memory": 0,
            "storage": 0,
            "reserved_memory": 0,
            "reserved_storage": 0,
            "accounts": 1,
            "ha_assets": 0,
            "api": {"level": 5, "total": 0, "errors": 0},
        })
    );
    assert_eq!(jetstream["limits"], json!({"default_max_consumers": 1000}));

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = directory.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server");
        let mut reference_server = ReferenceServer {
            child,
            directory: directory.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s85_jetstream_varz_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate /varz.jetstream differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping JetStream varz reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

#[derive(Clone, Copy)]
enum S86JetstreamConfigVariant {
    MapStoreDir,
    TopLevelStringEnable,
    MapDisabled,
}

impl S86JetstreamConfigVariant {
    const ALL: [Self; 3] = [
        Self::MapStoreDir,
        Self::TopLevelStringEnable,
        Self::MapDisabled,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::MapStoreDir => "map_store_dir",
            Self::TopLevelStringEnable => "top_level_string_enable",
            Self::MapDisabled => "map_disabled",
        }
    }

    fn enabled(self) -> bool {
        !matches!(self, Self::MapDisabled)
    }

    fn config_text(self, tcp_port: u16, monitor_port: u16, store_dir: &Path) -> String {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        let prefix = format!("host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\n");
        let jetstream = match self {
            Self::MapStoreDir => format!("jetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"),
            Self::TopLevelStringEnable => {
                format!("store_dir: \"{store_dir}\"\njetstream: \"enabled\"\n")
            }
            Self::MapDisabled => {
                format!("jetstream {{\n  enabled: false\n  store_dir: \"{store_dir}\"\n}}\n")
            }
        };
        format!("{prefix}{jetstream}")
    }
}

fn s86_jetstream_varz_view(jetstream: &Value) -> Value {
    if jetstream.as_object().is_some_and(serde_json::Map::is_empty) {
        return json!({
            "disabled": true,
            "jetstream": jetstream,
        });
    }
    let mut normalized = jetstream.clone();
    let config = normalized
        .get_mut("config")
        .and_then(Value::as_object_mut)
        .expect("S86 /varz.jetstream.config object");
    let store_dir = config
        .get("store_dir")
        .and_then(Value::as_str)
        .expect("S86 /varz.jetstream.config.store_dir string")
        .to_owned();
    let store_dir_ok = store_dir.ends_with("\\jetstream") || store_dir.ends_with("/jetstream");
    config.insert("store_dir".to_owned(), json!("<store_dir>"));
    json!({
        "disabled": false,
        "store_dir_ok": store_dir_ok,
        "jetstream": normalized,
    })
}

async fn s86_wait_zero_connections(monitor_port: u16) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let varz = http_json(monitor_port, "/varz").await;
        if varz["connections"].as_u64() == Some(0) {
            return varz;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "S86 readiness connection did not close: {varz}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn s86_jetstream_config_scenario(
    tcp_port: u16,
    monitor_port: u16,
    variant: S86JetstreamConfigVariant,
) -> Vec<Value> {
    let initial = http_json(monitor_port, "/varz").await;
    let mut events = vec![json!({
        "event": "jetstream_config_initial",
        "variant": variant.name(),
        "connections": initial["connections"],
        "js": s86_jetstream_varz_view(&initial["jetstream"]),
    })];
    let client = async_nats::ConnectOptions::new()
        .name(format!("s86-{}", variant.name()))
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S86 client connects");
    let after = s81_wait_one_connection(monitor_port).await;
    events.push(json!({
        "event": "jetstream_config_with_client",
        "variant": variant.name(),
        "connections": after["connections"],
        "js": s86_jetstream_varz_view(&after["jetstream"]),
    }));
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_config_file_enablement_and_store_dir_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "jetstream-config-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();

    let mut candidate_events = Vec::new();
    for variant in S86JetstreamConfigVariant::ALL {
        let directory = root.join(variant.name());
        let candidate_store = directory.join("candidate-store");
        let reference_store = directory.join("reference-store");
        std::fs::create_dir_all(&candidate_store).unwrap();
        std::fs::create_dir_all(&reference_store).unwrap();
        let candidate_tcp_port = free_port();
        let candidate_monitor_port = free_port();
        let candidate_config_path = directory.join("candidate.conf");
        std::fs::write(
            &candidate_config_path,
            variant.config_text(candidate_tcp_port, candidate_monitor_port, &candidate_store),
        )
        .unwrap();
        let mut config = ServerConfig::default();
        config.load_config_file(&candidate_config_path).unwrap();
        assert_eq!(config.jetstream, variant.enabled());
        assert_eq!(
            config
                .store_dir
                .as_ref()
                .map(|path| path.to_string_lossy().replace('\\', "/")),
            Some(candidate_store.to_string_lossy().replace('\\', "/"))
        );
        let candidate = Server::start(config)
            .await
            .expect("start candidate S86 JetStream config server");
        let events = s86_jetstream_config_scenario(
            candidate.addr().port(),
            candidate.monitor_addr().unwrap().port(),
            variant,
        )
        .await;
        candidate.shutdown().await;
        assert_eq!(events[0]["connections"], json!(0));
        assert_eq!(events[1]["connections"], json!(1));
        assert_eq!(events[0]["js"], events[1]["js"]);
        assert_eq!(events[0]["js"]["disabled"], json!(!variant.enabled()));
        if variant.enabled() {
            assert_eq!(events[0]["js"]["store_dir_ok"], json!(true));
            assert_eq!(
                events[0]["js"]["jetstream"]["config"]["max_storage"],
                json!(1_099_511_627_776u64)
            );
            assert!(
                events[0]["js"]["jetstream"]["config"]["max_memory"]
                    .as_u64()
                    .is_some_and(|bytes| bytes > 0),
                "S86 enabled variant must project positive max_memory: {}",
                events[0]
            );
            assert_eq!(events[0]["js"]["jetstream"]["stats"]["accounts"], json!(1));
        } else {
            assert_eq!(events[0]["js"]["jetstream"], json!({}));
        }
        candidate_events.extend(events);
    }

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        for variant in S86JetstreamConfigVariant::ALL {
            let directory = root.join(variant.name());
            let reference_store = directory.join("reference-store");
            let reference_tcp_port = free_port();
            let reference_monitor_port = free_port();
            let reference_config_path = directory.join("reference.conf");
            std::fs::write(
                &reference_config_path,
                variant.config_text(reference_tcp_port, reference_monitor_port, &reference_store),
            )
            .unwrap();
            let child = Command::new(&reference_path)
                .arg("-c")
                .arg(&reference_config_path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn reference nats-server for S86");
            let mut reference_server = ReferenceServer {
                child,
                directory: directory.clone(),
            };
            wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
            wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
            let _ = s86_wait_zero_connections(reference_monitor_port).await;
            reference_events.extend(
                s86_jetstream_config_scenario(reference_tcp_port, reference_monitor_port, variant)
                    .await,
            );
            reference_servers.push(reference_server);
        }
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate JetStream config-file enablement/store_dir differs from nats-server v2.15.4"
        );
    } else {
        eprintln!(
            "NATS_RS_REFERENCE_BIN is not set; skipping JetStream config-file reference diff"
        );
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

#[derive(Clone, Copy)]
enum S87JetstreamRuntimeVariant {
    AllOverrides,
    SyncAlways,
    ZeroOverrides,
}

impl S87JetstreamRuntimeVariant {
    const ALL: [Self; 3] = [Self::AllOverrides, Self::SyncAlways, Self::ZeroOverrides];

    fn name(self) -> &'static str {
        match self {
            Self::AllOverrides => "all_overrides",
            Self::SyncAlways => "sync_always",
            Self::ZeroOverrides => "zero_overrides",
        }
    }

    fn config_text(self, tcp_port: u16, monitor_port: u16, store_dir: &Path) -> String {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        let prefix = format!("host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\n");
        let jetstream = match self {
            Self::AllOverrides => format!(
                r#"jetstream {{
  store_dir: "{store_dir}"
  strict: false
  sync_interval: "5s"
  max_memory_store: "1G"
  max_file_store: "2G"
  domain: "S87DOMAIN"
  limits {{ default_max_consumers: 17 }}
}}
"#
            ),
            Self::SyncAlways => {
                format!("jetstream {{\n  store_dir: \"{store_dir}\"\n  sync: \"always\"\n}}\n")
            }
            Self::ZeroOverrides => format!(
                r#"jetstream {{
  store_dir: "{store_dir}"
  sync_interval: "0"
  max_memory_store: 0
  max_file_store: 0
  limits {{ default_max_consumers: 0 }}
}}
"#
            ),
        };
        format!("{prefix}{jetstream}")
    }
}

async fn s87_jetstream_runtime_scenario(
    tcp_port: u16,
    monitor_port: u16,
    variant: S87JetstreamRuntimeVariant,
) -> Vec<Value> {
    let initial = http_json(monitor_port, "/varz").await;
    let mut events = vec![json!({
        "event": "jetstream_runtime_initial",
        "variant": variant.name(),
        "connections": initial["connections"],
        "js": s86_jetstream_varz_view(&initial["jetstream"]),
    })];
    let client = async_nats::ConnectOptions::new()
        .name(format!("s87-{}", variant.name()))
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S87 client connects");
    let after = s81_wait_one_connection(monitor_port).await;
    events.push(json!({
        "event": "jetstream_runtime_with_client",
        "variant": variant.name(),
        "connections": after["connections"],
        "js": s86_jetstream_varz_view(&after["jetstream"]),
    }));
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_runtime_config_fields_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "jetstream-runtime-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();

    let mut candidate_events = Vec::new();
    for variant in S87JetstreamRuntimeVariant::ALL {
        let directory = root.join(variant.name());
        let candidate_store = directory.join("candidate-store");
        let reference_store = directory.join("reference-store");
        std::fs::create_dir_all(&candidate_store).unwrap();
        std::fs::create_dir_all(&reference_store).unwrap();
        let candidate_tcp_port = free_port();
        let candidate_monitor_port = free_port();
        let candidate_config_path = directory.join("candidate.conf");
        std::fs::write(
            &candidate_config_path,
            variant.config_text(candidate_tcp_port, candidate_monitor_port, &candidate_store),
        )
        .unwrap();
        let mut config = ServerConfig::default();
        config.load_config_file(&candidate_config_path).unwrap();
        match variant {
            S87JetstreamRuntimeVariant::AllOverrides => {
                assert!(!config.jetstream_strict);
                assert_eq!(config.jetstream_sync_interval, Duration::from_secs(5));
                assert!(!config.jetstream_sync_always);
                assert_eq!(config.jetstream_max_memory, Some(1 << 30));
                assert_eq!(config.jetstream_max_storage, Some(2 << 30));
                assert_eq!(config.jetstream_domain, "S87DOMAIN");
                assert_eq!(config.jetstream_default_max_consumers, 17);
            }
            S87JetstreamRuntimeVariant::SyncAlways => {
                assert!(config.jetstream_strict);
                assert_eq!(config.jetstream_sync_interval, Duration::from_secs(120));
                assert!(config.jetstream_sync_always);
                assert_eq!(config.jetstream_max_memory, None);
                assert_eq!(config.jetstream_max_storage, None);
                assert!(config.jetstream_domain.is_empty());
                assert_eq!(config.jetstream_default_max_consumers, 1000);
            }
            S87JetstreamRuntimeVariant::ZeroOverrides => {
                assert_eq!(config.jetstream_sync_interval, Duration::ZERO);
                assert!(!config.jetstream_sync_always);
                assert_eq!(config.jetstream_max_memory, Some(0));
                assert_eq!(config.jetstream_max_storage, Some(0));
                assert_eq!(config.jetstream_default_max_consumers, 1000);
            }
        }
        let candidate = Server::start(config)
            .await
            .expect("start candidate S87 JetStream runtime config server");
        let events = s87_jetstream_runtime_scenario(
            candidate.addr().port(),
            candidate.monitor_addr().unwrap().port(),
            variant,
        )
        .await;
        candidate.shutdown().await;
        assert_eq!(events[0]["connections"], json!(0));
        assert_eq!(events[1]["connections"], json!(1));
        assert_eq!(events[0]["js"], events[1]["js"]);
        let config_view = &events[0]["js"]["jetstream"]["config"];
        match variant {
            S87JetstreamRuntimeVariant::AllOverrides => {
                assert!(config_view.get("strict").is_none());
                assert_eq!(config_view["max_memory"], json!(1 << 30));
                assert_eq!(config_view["max_storage"], json!(2_i64 << 30));
                assert_eq!(config_view["sync_interval"], json!(5_000_000_000u64));
                assert_eq!(config_view["domain"], json!("S87DOMAIN"));
                assert_eq!(
                    events[0]["js"]["jetstream"]["limits"],
                    json!({"default_max_consumers": 17})
                );
            }
            S87JetstreamRuntimeVariant::SyncAlways => {
                assert_eq!(config_view["strict"], json!(true));
                assert_eq!(config_view["sync_interval"], json!(120_000_000_000u64));
                assert_eq!(config_view["sync_always"], json!(true));
                assert!(config_view.get("domain").is_none());
                assert!(
                    config_view["max_memory"]
                        .as_u64()
                        .is_some_and(|bytes| bytes > 0)
                );
                assert_eq!(
                    events[0]["js"]["jetstream"]["limits"],
                    json!({"default_max_consumers": 1000})
                );
            }
            S87JetstreamRuntimeVariant::ZeroOverrides => {
                assert_eq!(config_view["max_memory"], json!(0));
                assert_eq!(config_view["max_storage"], json!(0));
                assert!(config_view.get("sync_interval").is_none());
                assert!(config_view.get("sync_always").is_none());
                assert!(config_view.get("domain").is_none());
                assert_eq!(config_view["strict"], json!(true));
                assert_eq!(
                    events[0]["js"]["jetstream"]["limits"],
                    json!({"default_max_consumers": 1000})
                );
            }
        }
        candidate_events.extend(events);
    }

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        for variant in S87JetstreamRuntimeVariant::ALL {
            let directory = root.join(variant.name());
            let reference_store = directory.join("reference-store");
            let reference_tcp_port = free_port();
            let reference_monitor_port = free_port();
            let reference_config_path = directory.join("reference.conf");
            std::fs::write(
                &reference_config_path,
                variant.config_text(reference_tcp_port, reference_monitor_port, &reference_store),
            )
            .unwrap();
            let child = Command::new(&reference_path)
                .arg("-c")
                .arg(&reference_config_path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn reference nats-server for S87");
            let mut reference_server = ReferenceServer {
                child,
                directory: directory.clone(),
            };
            wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
            wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
            let _ = s86_wait_zero_connections(reference_monitor_port).await;
            reference_events.extend(
                s87_jetstream_runtime_scenario(reference_tcp_port, reference_monitor_port, variant)
                    .await,
            );
            reference_servers.push(reference_server);
        }
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate JetStream runtime config differs from nats-server v2.15.4"
        );
    } else {
        eprintln!(
            "NATS_RS_REFERENCE_BIN is not set; skipping JetStream runtime config reference diff"
        );
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

#[derive(Clone, Copy)]
enum S88JetstreamLimitsVariant {
    AllLimits,
    ZeroLimits,
}

impl S88JetstreamLimitsVariant {
    const ALL: [Self; 2] = [Self::AllLimits, Self::ZeroLimits];

    fn name(self) -> &'static str {
        match self {
            Self::AllLimits => "all_limits",
            Self::ZeroLimits => "zero_limits",
        }
    }

    fn config_text(self, tcp_port: u16, monitor_port: u16, store_dir: &Path) -> String {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        let prefix = format!("host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\n");
        let limits = match self {
            Self::AllLimits => {
                r#"limits {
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
"#
            }
            Self::ZeroLimits => {
                r#"limits {
    max_request_batch: 0
    max_ack_pending: 0
    max_ha_assets: 0
    duplicate_window: "0"
    default_max_consumers: 0
    batch {
      max_inflight_per_stream: 0
      max_inflight_total: 0
      max_msgs: 0
      timeout: "0"
    }
  }
"#
            }
        };
        format!("{prefix}jetstream {{\n  store_dir: \"{store_dir}\"\n  {limits}}}\n")
    }
}

async fn s88_jetstream_limits_scenario(
    tcp_port: u16,
    monitor_port: u16,
    variant: S88JetstreamLimitsVariant,
) -> Vec<Value> {
    let initial = http_json(monitor_port, "/varz").await;
    let mut events = vec![json!({
        "event": "jetstream_limits_initial",
        "variant": variant.name(),
        "connections": initial["connections"],
        "js": s86_jetstream_varz_view(&initial["jetstream"]),
    })];
    let client = async_nats::ConnectOptions::new()
        .name(format!("s88-{}", variant.name()))
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S88 client connects");
    let after = s81_wait_one_connection(monitor_port).await;
    events.push(json!({
        "event": "jetstream_limits_with_client",
        "variant": variant.name(),
        "connections": after["connections"],
        "js": s86_jetstream_varz_view(&after["jetstream"]),
    }));
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_limits_fields_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "jetstream-limits-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();

    let mut candidate_events = Vec::new();
    for variant in S88JetstreamLimitsVariant::ALL {
        let directory = root.join(variant.name());
        let candidate_store = directory.join("candidate-store");
        let reference_store = directory.join("reference-store");
        std::fs::create_dir_all(&candidate_store).unwrap();
        std::fs::create_dir_all(&reference_store).unwrap();
        let candidate_tcp_port = free_port();
        let candidate_monitor_port = free_port();
        let candidate_config_path = directory.join("candidate.conf");
        std::fs::write(
            &candidate_config_path,
            variant.config_text(candidate_tcp_port, candidate_monitor_port, &candidate_store),
        )
        .unwrap();
        let mut config = ServerConfig::default();
        config.load_config_file(&candidate_config_path).unwrap();
        if matches!(variant, S88JetstreamLimitsVariant::AllLimits) {
            assert_eq!(config.jetstream_max_request_batch, 32);
            assert_eq!(config.jetstream_max_ack_pending, 64);
            assert_eq!(config.jetstream_max_ha_assets, 5);
            assert_eq!(
                config.jetstream_max_duplicate_window,
                Duration::from_secs(30)
            );
            assert_eq!(config.jetstream_default_max_consumers, 17);
            assert_eq!(config.jetstream_max_batch_inflight_per_stream, 7);
            assert_eq!(config.jetstream_max_batch_inflight_total, 9);
            assert_eq!(config.jetstream_max_batch_size, 128);
            assert_eq!(
                config.jetstream_max_batch_timeout,
                Duration::from_millis(250)
            );
        } else {
            assert_eq!(config.jetstream_max_request_batch, 0);
            assert_eq!(config.jetstream_max_ack_pending, 0);
            assert_eq!(config.jetstream_max_ha_assets, 0);
            assert_eq!(config.jetstream_max_duplicate_window, Duration::ZERO);
            assert_eq!(config.jetstream_default_max_consumers, 1000);
            assert_eq!(config.jetstream_max_batch_inflight_per_stream, 0);
            assert_eq!(config.jetstream_max_batch_inflight_total, 0);
            assert_eq!(config.jetstream_max_batch_size, 0);
            assert_eq!(config.jetstream_max_batch_timeout, Duration::ZERO);
        }
        let candidate = Server::start(config)
            .await
            .expect("start candidate S88 JetStream limits server");
        let events = s88_jetstream_limits_scenario(
            candidate.addr().port(),
            candidate.monitor_addr().unwrap().port(),
            variant,
        )
        .await;
        candidate.shutdown().await;
        assert_eq!(events[0]["connections"], json!(0));
        assert_eq!(events[1]["connections"], json!(1));
        assert_eq!(events[0]["js"], events[1]["js"]);
        let expected_limits = if matches!(variant, S88JetstreamLimitsVariant::AllLimits) {
            json!({
                "default_max_consumers": 17,
                "max_request_batch": 32,
                "max_ack_pending": 64,
                "max_ha_assets": 5,
                "max_duplicate_window": 30_000_000_000u64,
                "max_batch_inflight_per_stream": 7,
                "max_batch_inflight_total": 9,
                "max_batch_size": 128,
                "max_batch_timeout": 250_000_000u64,
            })
        } else {
            json!({"default_max_consumers": 1000})
        };
        assert_eq!(
            events[0]["js"]["jetstream"]["limits"], expected_limits,
            "candidate limits projection mismatch"
        );
        candidate_events.extend(events);
    }

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        for variant in S88JetstreamLimitsVariant::ALL {
            let directory = root.join(variant.name());
            let reference_store = directory.join("reference-store");
            let reference_tcp_port = free_port();
            let reference_monitor_port = free_port();
            let reference_config_path = directory.join("reference.conf");
            std::fs::write(
                &reference_config_path,
                variant.config_text(reference_tcp_port, reference_monitor_port, &reference_store),
            )
            .unwrap();
            let child = Command::new(&reference_path)
                .arg("-c")
                .arg(&reference_config_path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn reference nats-server for S88");
            let mut reference_server = ReferenceServer {
                child,
                directory: directory.clone(),
            };
            wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
            wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
            let _ = s86_wait_zero_connections(reference_monitor_port).await;
            reference_events.extend(
                s88_jetstream_limits_scenario(reference_tcp_port, reference_monitor_port, variant)
                    .await,
            );
            reference_servers.push(reference_server);
        }
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate JetStream limits differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping JetStream limits reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s89_jetstream_stats_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let initial = http_json(monitor_port, "/varz").await;
    let mut events = vec![json!({
        "event": "jetstream_stats_initial",
        "connections": initial["connections"],
        "stats": initial["jetstream"]["stats"],
    })];
    let client = async_nats::ConnectOptions::new()
        .name("s89-varz")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S89 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S89".to_owned(),
            subjects: vec!["s89.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S89 create stream");
    let _consumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "s89.>".to_owned(),
            ..Default::default()
        })
        .await
        .expect("official async-nats S89 create consumer");
    for payload in [b"one".as_slice(), b"two".as_slice()] {
        jetstream
            .publish("s89.a", payload.to_vec().into())
            .await
            .expect("S89 JetStream publish request")
            .await
            .expect("S89 JetStream publish ack");
    }
    let after = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "jetstream_stats_after_stream_and_api",
        "connections": after["connections"],
        "stats": after["jetstream"]["stats"],
    }));
    drop(_consumer);
    drop(stream);
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn varz_jetstream_stats_with_stream_and_api_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("varz-jetstream-stats-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S89 JetStream stats server");
    let candidate_events = s89_jetstream_stats_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;
    assert_eq!(candidate_events[0]["connections"], json!(0));
    assert_eq!(candidate_events[0]["stats"]["memory"], json!(0));
    assert_eq!(candidate_events[0]["stats"]["api"]["total"], json!(0));
    let after = &candidate_events[1]["stats"];
    assert_eq!(after["storage"], json!(0));
    assert_eq!(after["accounts"], json!(1));
    assert_eq!(after["ha_assets"], json!(0));
    assert_eq!(after["api"], json!({"level": 5, "total": 2, "errors": 0}));
    assert!(
        after["memory"].as_u64().is_some_and(|bytes| bytes > 0),
        "S89 stream memory must be positive: {after}"
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S89");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s89_jetstream_stats_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate /varz.jetstream.stats differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping JetStream stats reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s90_jetstream_file_stats_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let initial_varz = http_json(monitor_port, "/varz").await;
    let initial_jsz = http_json(monitor_port, "/jsz").await;
    let mut events = vec![json!({
        "event": "jetstream_file_stats_initial",
        "connections": initial_varz["connections"],
        "stats": initial_varz["jetstream"]["stats"],
        "jsz": {
            "memory": initial_jsz["memory"],
            "storage": initial_jsz["storage"],
            "bytes": initial_jsz["bytes"],
        },
    })];
    let client = async_nats::ConnectOptions::new()
        .name("s90-file")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S90 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S90".to_owned(),
            subjects: vec!["s90.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::File,
            ..Default::default()
        })
        .await
        .expect("official async-nats S90 create file stream");
    for payload in [b"one".as_slice(), b"two".as_slice()] {
        jetstream
            .publish("s90.a", payload.to_vec().into())
            .await
            .expect("S90 JetStream publish request")
            .await
            .expect("S90 JetStream publish ack");
    }
    let account = jetstream
        .query_account()
        .await
        .expect("official async-nats S90 query_account");
    let after_varz = http_json(monitor_port, "/varz").await;
    let after_jsz = http_json(monitor_port, "/jsz").await;
    events.push(json!({
        "event": "jetstream_file_stats_after_stream",
        "connections": after_varz["connections"],
        "stats": after_varz["jetstream"]["stats"],
        "jsz": {
            "memory": after_jsz["memory"],
            "storage": after_jsz["storage"],
            "bytes": after_jsz["bytes"],
        },
        "account": {
            "memory": account.memory,
            "storage": account.storage,
            "reserved_memory": account.reserved_memory,
            "reserved_storage": account.reserved_storage,
            "streams": account.streams,
            "consumers": account.consumers,
        },
    }));
    drop(stream);
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn varz_and_jsz_file_storage_stats_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("jetstream-file-stats-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S90 file storage stats server");
    let candidate_events = s90_jetstream_file_stats_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;
    assert_eq!(candidate_events[0]["stats"]["memory"], json!(0));
    assert_eq!(candidate_events[0]["stats"]["storage"], json!(0));
    assert_eq!(
        candidate_events[0]["jsz"],
        json!({"memory":0,"storage":0,"bytes":0})
    );
    let after = &candidate_events[1];
    assert_eq!(after["stats"]["memory"], json!(0));
    assert_eq!(after["stats"]["storage"], after["jsz"]["storage"]);
    assert_eq!(after["stats"]["storage"], after["jsz"]["bytes"]);
    assert_eq!(after["account"]["memory"], json!(0));
    assert_eq!(after["account"]["storage"], after["stats"]["storage"]);
    assert_eq!(after["account"]["reserved_memory"], json!(0));
    assert_eq!(after["account"]["reserved_storage"], json!(0));
    assert_eq!(after["account"]["streams"], json!(1));
    assert_eq!(after["account"]["consumers"], json!(0));
    assert_eq!(after["stats"]["accounts"], json!(1));
    assert_eq!(after["stats"]["ha_assets"], json!(0));
    assert_eq!(
        after["stats"]["api"],
        json!({"level": 5, "total": 2, "errors": 0})
    );
    assert!(
        after["stats"]["storage"]
            .as_u64()
            .is_some_and(|bytes| bytes > 0),
        "S90 file storage must be positive: {after}"
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S90");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s90_jetstream_file_stats_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate file storage varz/jsz stats differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping file storage stats reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

#[derive(Clone, Copy)]
enum S91JszConfigVariant {
    Overrides,
    Defaults,
}

impl S91JszConfigVariant {
    const ALL: [Self; 2] = [Self::Overrides, Self::Defaults];

    fn name(self) -> &'static str {
        match self {
            Self::Overrides => "overrides",
            Self::Defaults => "defaults",
        }
    }

    fn config_text(self, tcp_port: u16, monitor_port: u16, store_dir: &Path) -> String {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        let prefix = format!("host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\n");
        let jetstream = match self {
            Self::Overrides => format!(
                r#"jetstream {{
  store_dir: "{store_dir}"
  strict: false
  sync_interval: "5s"
  max_memory_store: "1G"
  max_file_store: "2G"
  domain: "S91DOMAIN"
  limits {{ default_max_consumers: 17 }}
}}
"#
            ),
            Self::Defaults => {
                format!("jetstream {{\n  store_dir: \"{store_dir}\"\n}}\n")
            }
        };
        format!("{prefix}{jetstream}")
    }
}

fn s91_jsz_config_view(jsz: &Value) -> Value {
    let mut config = jsz["config"].clone();
    let store_dir = config["store_dir"]
        .as_str()
        .expect("S91 /jsz.config.store_dir string")
        .to_owned();
    let store_dir_ok = store_dir.ends_with("\\jetstream") || store_dir.ends_with("/jetstream");
    config["store_dir"] = json!("<store_dir>");
    json!({
        "store_dir_ok": store_dir_ok,
        "config": config,
        "limits": jsz["limits"],
    })
}

async fn s91_jsz_config_scenario(
    tcp_port: u16,
    monitor_port: u16,
    variant: S91JszConfigVariant,
) -> Vec<Value> {
    let client = async_nats::ConnectOptions::new()
        .name(format!("s91-{}", variant.name()))
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S91 client connects");
    let after = s81_wait_one_connection(monitor_port).await;
    let jsz = http_json(monitor_port, "/jsz").await;
    let events = vec![json!({
        "event": "jsz_config",
        "variant": variant.name(),
        "connections": after["connections"],
        "jsz": s91_jsz_config_view(&jsz),
    })];
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsz_config_limits_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("jsz-config-differential-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let mut candidate_events = Vec::new();
    for variant in S91JszConfigVariant::ALL {
        let directory = root.join(variant.name());
        let candidate_store = directory.join("candidate-store");
        let reference_store = directory.join("reference-store");
        std::fs::create_dir_all(&candidate_store).unwrap();
        std::fs::create_dir_all(&reference_store).unwrap();
        let candidate_tcp_port = free_port();
        let candidate_monitor_port = free_port();
        let candidate_config_path = directory.join("candidate.conf");
        std::fs::write(
            &candidate_config_path,
            variant.config_text(candidate_tcp_port, candidate_monitor_port, &candidate_store),
        )
        .unwrap();
        let mut config = ServerConfig::default();
        config.load_config_file(&candidate_config_path).unwrap();
        if matches!(variant, S91JszConfigVariant::Overrides) {
            assert!(!config.jetstream_strict);
            assert_eq!(config.jetstream_sync_interval, Duration::from_secs(5));
            assert_eq!(config.jetstream_max_memory, Some(1 << 30));
            assert_eq!(config.jetstream_max_storage, Some(2_i64 << 30));
            assert_eq!(config.jetstream_domain, "S91DOMAIN");
            assert_eq!(config.jetstream_default_max_consumers, 17);
        }
        let candidate = Server::start(config)
            .await
            .expect("start candidate S91 jsz config server");
        let events = s91_jsz_config_scenario(
            candidate.addr().port(),
            candidate.monitor_addr().unwrap().port(),
            variant,
        )
        .await;
        candidate.shutdown().await;
        assert_eq!(events[0]["connections"], json!(1));
        let view = &events[0]["jsz"];
        assert_eq!(view["store_dir_ok"], json!(true));
        if matches!(variant, S91JszConfigVariant::Overrides) {
            assert_eq!(view["config"]["max_memory"], json!(1 << 30));
            assert_eq!(view["config"]["max_storage"], json!(2_i64 << 30));
            assert_eq!(view["config"]["sync_interval"], json!(5_000_000_000u64));
            assert_eq!(view["config"]["compress_ok"], json!(true));
            assert_eq!(view["config"]["domain"], json!("S91DOMAIN"));
            assert!(view["config"].get("strict").is_none());
            assert_eq!(view["limits"], json!({"default_max_consumers": 17}));
        } else {
            assert_eq!(view["config"]["max_storage"], json!(1_099_511_627_776u64));
            assert_eq!(view["config"]["sync_interval"], json!(120_000_000_000u64));
            assert_eq!(view["config"]["strict"], json!(true));
            assert!(
                view["config"]["max_memory"]
                    .as_u64()
                    .is_some_and(|bytes| bytes > 0)
            );
            assert!(view["config"].get("compress_ok").is_none());
            assert!(view["config"].get("domain").is_none());
            assert_eq!(view["limits"], json!({"default_max_consumers": 1000}));
        }
        candidate_events.extend(events);
    }

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        for variant in S91JszConfigVariant::ALL {
            let directory = root.join(variant.name());
            let reference_store = directory.join("reference-store");
            let reference_tcp_port = free_port();
            let reference_monitor_port = free_port();
            let reference_config_path = directory.join("reference.conf");
            std::fs::write(
                &reference_config_path,
                variant.config_text(reference_tcp_port, reference_monitor_port, &reference_store),
            )
            .unwrap();
            let child = Command::new(&reference_path)
                .arg("-c")
                .arg(&reference_config_path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn reference nats-server for S91");
            let mut reference_server = ReferenceServer {
                child,
                directory: directory.clone(),
            };
            wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
            wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
            let _ = s86_wait_zero_connections(reference_monitor_port).await;
            reference_events.extend(
                s91_jsz_config_scenario(reference_tcp_port, reference_monitor_port, variant).await,
            );
            reference_servers.push(reference_server);
        }
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate /jsz.config differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping /jsz config reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s92_consumer_limit_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let client = async_nats::ConnectOptions::new()
        .name("s92-limit")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S92 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S92".to_owned(),
            subjects: vec!["s92.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S92 create stream");
    let consumer1 = async_nats::jetstream::consumer::pull::Config {
        durable_name: Some("C1".to_owned()),
        ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
        ..Default::default()
    };
    let first = stream.create_consumer(consumer1.clone()).await;
    let second = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C2".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await;
    let second_error = match second {
        Ok(_) => "unexpected success".to_owned(),
        Err(error) => error.to_string(),
    };
    let recreated = stream.create_consumer(consumer1).await.is_ok();
    let stream_with_two = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S92B".to_owned(),
            subjects: vec!["s92b.>".to_owned()],
            max_consumers: 2,
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S92 create stream with max_consumers=2");
    let mut two_created = true;
    for name in ["B1", "B2"] {
        two_created &= stream_with_two
            .create_consumer(async_nats::jetstream::consumer::pull::Config {
                durable_name: Some(name.to_owned()),
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                ..Default::default()
            })
            .await
            .is_ok();
    }
    let third = stream_with_two
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("B3".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await;
    let third_error = match third {
        Ok(_) => "unexpected success".to_owned(),
        Err(error) => error.to_string(),
    };
    let varz = http_json(monitor_port, "/varz").await;
    let events = vec![json!({
        "event": "consumer_limit",
        "connections": varz["connections"],
        "limits": varz["jetstream"]["limits"],
        "first_created": first.is_ok(),
        "second_error": second_error,
        "first_recreated": recreated,
        "stream_limit_two_created": two_created,
        "stream_limit_third_error": third_error,
    })];
    drop(stream);
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_default_max_consumers_limit_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-consumer-limit-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n  limits {{ default_max_consumers: 1 }}\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S92 consumer limit server");
    let candidate_events = s92_consumer_limit_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;
    assert_eq!(candidate_events[0]["connections"], json!(1));
    assert_eq!(
        candidate_events[0]["limits"],
        json!({"default_max_consumers": 1})
    );
    assert_eq!(candidate_events[0]["first_created"], json!(true));
    assert_eq!(candidate_events[0]["first_recreated"], json!(true));
    let error = candidate_events[0]["second_error"].as_str().unwrap();
    assert!(
        error.contains("maximum consumers limit reached") && error.contains("10026"),
        "unexpected S92 consumer limit error: {error}"
    );
    assert_eq!(candidate_events[0]["stream_limit_two_created"], json!(true));
    let stream_error = candidate_events[0]["stream_limit_third_error"]
        .as_str()
        .unwrap();
    assert!(
        stream_error.contains("maximum consumers limit reached") && stream_error.contains("10026"),
        "unexpected S92 stream max_consumers error: {stream_error}"
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S92");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s92_consumer_limit_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate default max consumers enforcement differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping consumer limit reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn js_publish_outcome(
    jetstream: &async_nats::jetstream::Context,
    subject: &str,
    headers: Option<async_nats::HeaderMap>,
    payload: &[u8],
) -> Value {
    let bytes = Bytes::copy_from_slice(payload);
    let pending = match headers {
        Some(headers) => {
            jetstream
                .publish_with_headers(subject.to_owned(), headers, bytes)
                .await
        }
        None => jetstream.publish(subject.to_owned(), bytes).await,
    };
    match pending {
        Ok(ack) => match ack.await {
            Ok(ack) => json!({"ok": true, "seq": ack.sequence, "error": ""}),
            Err(error) => json!({"ok": false, "seq": 0, "error": error.to_string()}),
        },
        Err(error) => json!({"ok": false, "seq": 0, "error": format!("publish: {error}")}),
    }
}

async fn s93_stream_message_size_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s93-size")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S93 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S93".to_owned(),
            subjects: vec!["s93.>".to_owned()],
            max_message_size: 20,
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S93 create stream with max_message_size=20");
    let mut short_headers = async_nats::HeaderMap::new();
    short_headers.insert("X-K", "v");
    let mut long_headers = async_nats::HeaderMap::new();
    long_headers.insert("X-Long", "1234567890");
    let plain_at_limit = js_publish_outcome(&jetstream, "s93.plain", None, &[b'x'; 20]).await;
    let plain_over_limit = js_publish_outcome(&jetstream, "s93.plain", None, &[b'x'; 21]).await;
    let header_empty_at_limit =
        js_publish_outcome(&jetstream, "s93.header", Some(short_headers.clone()), &[]).await;
    let header_payload_over_limit =
        js_publish_outcome(&jetstream, "s93.header", Some(short_headers), b"x").await;
    let header_only_over_limit =
        js_publish_outcome(&jetstream, "s93.header", Some(long_headers), &[]).await;
    let info = stream
        .info()
        .await
        .expect("official async-nats S93 stream info");
    let mut events = vec![json!({
        "event": "max_message_size_with_headers",
        "max_message_size": 20,
        "plain_at_limit": plain_at_limit,
        "plain_over_limit": plain_over_limit,
        "header_empty_at_limit": header_empty_at_limit,
        "header_payload_over_limit": header_payload_over_limit,
        "header_only_over_limit": header_only_over_limit,
        "state": {
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        },
    })];

    let mut header_stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S93H".to_owned(),
            subjects: vec!["s93h.>".to_owned()],
            max_message_size: -1,
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S93 create header limit stream");
    let mut at_limit_headers = async_nats::HeaderMap::new();
    at_limit_headers.insert("X", "a".repeat(65_518));
    let mut over_limit_headers = async_nats::HeaderMap::new();
    over_limit_headers.insert("X", "a".repeat(65_519));
    let header_at_limit =
        js_publish_outcome(&jetstream, "s93h.at", Some(at_limit_headers), &[]).await;
    let header_over_limit =
        js_publish_outcome(&jetstream, "s93h.over", Some(over_limit_headers), &[]).await;
    let info = header_stream
        .info()
        .await
        .expect("official async-nats S93 header stream info");
    events.push(json!({
        "event": "max_header_size",
        "header_at_limit": header_at_limit,
        "header_over_limit": header_over_limit,
        "state": {
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        },
    }));
    drop(stream);
    drop(header_stream);
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_stream_message_and_header_size_limits_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-stream-size-limit-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S93 message size limit server");
    let candidate_events = s93_stream_message_size_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;
    assert_eq!(candidate_events[0]["plain_at_limit"]["seq"], json!(1));
    assert_eq!(candidate_events[0]["plain_over_limit"]["ok"], json!(false));
    assert!(
        candidate_events[0]["plain_over_limit"]["error"]
            .as_str()
            .unwrap()
            .contains("message size exceeds maximum allowed")
    );
    assert_eq!(
        candidate_events[0]["header_empty_at_limit"]["seq"],
        json!(2)
    );
    assert_eq!(
        candidate_events[0]["header_payload_over_limit"]["ok"],
        json!(false)
    );
    assert!(
        candidate_events[0]["header_payload_over_limit"]["error"]
            .as_str()
            .unwrap()
            .contains("10054")
    );
    assert_eq!(
        candidate_events[0]["header_only_over_limit"]["ok"],
        json!(false)
    );
    assert_eq!(
        candidate_events[0]["state"],
        json!({"messages": 2, "first_seq": 1, "last_seq": 2})
    );
    assert_eq!(candidate_events[1]["header_at_limit"]["seq"], json!(1));
    assert_eq!(candidate_events[1]["header_over_limit"]["ok"], json!(false));
    assert!(
        candidate_events[1]["header_over_limit"]["error"]
            .as_str()
            .unwrap()
            .contains("header size exceeds maximum allowed of 64k")
    );
    assert_eq!(
        candidate_events[1]["state"],
        json!({"messages": 1, "first_seq": 1, "last_seq": 1})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S93");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s93_stream_message_size_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate stream message/header size limits differ from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping stream size limit reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s94_request_info_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s94-request-info")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S94 client connects");
    let mut core = client
        .subscribe("s94.>")
        .await
        .expect("official async-nats S94 core subscription");
    client.flush().await.expect("S94 flush subscription");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S94".to_owned(),
            subjects: vec!["s94.>".to_owned()],
            max_message_size: 30,
            allow_direct: true,
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S94 create stream");
    let request_info = "a".repeat(60);
    let mut first_headers = async_nats::HeaderMap::new();
    first_headers.insert("Nats-Request-Info", request_info.clone());
    first_headers.insert("X-Keep", "v");
    let first = js_publish_outcome(&jetstream, "s94.header", Some(first_headers), &[]).await;
    let core_first = tokio::time::timeout(Duration::from_secs(3), core.next())
        .await
        .expect("S94 first core message timeout")
        .expect("S94 first core message");
    let core_first_request_info = core_first
        .headers
        .as_ref()
        .and_then(|headers| headers.get("Nats-Request-Info"))
        .map(|value| value.as_str().to_owned());
    let core_first_keep = core_first
        .headers
        .as_ref()
        .and_then(|headers| headers.get("X-Keep"))
        .map(|value| value.as_str().to_owned());
    let first_seq = first["seq"].as_u64().unwrap_or(0);
    let stored_first = stream
        .direct_get(first_seq)
        .await
        .expect("official async-nats S94 direct get first");
    let stored_first_request_info = stored_first
        .headers
        .get("Nats-Request-Info")
        .map(|value| value.as_str().to_owned());
    let stored_first_keep = stored_first
        .headers
        .get("X-Keep")
        .map(|value| value.as_str().to_owned());

    let mut second_headers = async_nats::HeaderMap::new();
    second_headers.insert("Nats-Request-Info", request_info.clone());
    let second = js_publish_outcome(&jetstream, "s94.only", Some(second_headers), &[]).await;
    let core_second = tokio::time::timeout(Duration::from_secs(3), core.next())
        .await
        .expect("S94 second core message timeout")
        .expect("S94 second core message");
    let core_second_request_info = core_second
        .headers
        .as_ref()
        .and_then(|headers| headers.get("Nats-Request-Info"))
        .map(|value| value.as_str().to_owned());
    let second_seq = second["seq"].as_u64().unwrap_or(0);
    let stored_second = stream
        .direct_get(second_seq)
        .await
        .expect("official async-nats S94 direct get second");
    let stored_second_request_info = stored_second
        .headers
        .get("Nats-Request-Info")
        .map(|value| value.as_str().to_owned());
    let info = stream
        .info()
        .await
        .expect("official async-nats S94 stream info");
    let events = vec![json!({
        "event": "request_info_header",
        "request_info": request_info,
        "first": first,
        "core_first_request_info": core_first_request_info,
        "core_first_keep": core_first_keep,
        "stored_first_request_info": stored_first_request_info,
        "stored_first_keep": stored_first_keep,
        "second": second,
        "core_second_request_info": core_second_request_info,
        "stored_second_request_info": stored_second_request_info,
        "state": {
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        },
    })];
    drop(stream);
    drop(client);
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_request_info_header_stripped_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-request-info-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S94 request-info server");
    let candidate_events = s94_request_info_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;
    let request_info = "a".repeat(60);
    assert_eq!(candidate_events[0]["first"]["ok"], json!(true));
    assert_eq!(candidate_events[0]["first"]["seq"], json!(1));
    assert_eq!(
        candidate_events[0]["core_first_request_info"],
        json!(request_info)
    );
    assert_eq!(candidate_events[0]["core_first_keep"], json!("v"));
    assert_eq!(
        candidate_events[0]["stored_first_request_info"],
        Value::Null
    );
    assert_eq!(candidate_events[0]["stored_first_keep"], json!("v"));
    assert_eq!(candidate_events[0]["second"]["ok"], json!(true));
    assert_eq!(candidate_events[0]["second"]["seq"], json!(2));
    assert_eq!(
        candidate_events[0]["core_second_request_info"],
        json!(request_info)
    );
    assert_eq!(
        candidate_events[0]["stored_second_request_info"],
        Value::Null
    );
    assert_eq!(
        candidate_events[0]["state"],
        json!({"messages": 2, "first_seq": 1, "last_seq": 2})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S94");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s94_request_info_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate Nats-Request-Info stripping differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping request-info reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn js_expected_publish_outcome(
    jetstream: &async_nats::jetstream::Context,
    subject: &str,
    publish: async_nats::jetstream::message::PublishMessage,
) -> Value {
    match jetstream.send_publish(subject.to_owned(), publish).await {
        Ok(ack) => match ack.await {
            Ok(ack) => json!({"ok": true, "seq": ack.sequence, "error": ""}),
            Err(error) => json!({"ok": false, "seq": 0, "error": error.to_string()}),
        },
        Err(error) => json!({"ok": false, "seq": 0, "error": format!("publish: {error}")}),
    }
}

async fn js_counter_publish_outcome(
    jetstream: &async_nats::jetstream::Context,
    subject: &str,
    publish: async_nats::jetstream::message::PublishMessage,
) -> Value {
    match jetstream.send_publish(subject.to_owned(), publish).await {
        Ok(ack) => match ack.await {
            Ok(ack) => json!({
                "ok": true,
                "seq": ack.sequence,
                "value": ack.value,
                "duplicate": ack.duplicate,
                "error": "",
            }),
            Err(error) => json!({
                "ok": false,
                "seq": 0,
                "value": null,
                "duplicate": false,
                "error": error.to_string(),
            }),
        },
        Err(error) => json!({
            "ok": false,
            "seq": 0,
            "value": null,
            "duplicate": false,
            "error": format!("publish: {error}"),
        }),
    }
}

async fn s102_wait_messages(
    stream: &mut async_nats::jetstream::stream::Stream,
    expected: u64,
    timeout: Duration,
) -> Value {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let info = stream
            .info()
            .await
            .expect("official async-nats S102 stream info");
        if info.state.messages == expected {
            return json!({
                "messages": info.state.messages,
                "first_seq": info.state.first_sequence,
                "last_seq": info.state.last_sequence,
            });
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "S102 timed out waiting for messages={expected}, got {}",
            info.state.messages
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn s103_typed_delete_outcome(
    stream: &mut async_nats::jetstream::stream::Stream,
    sequence: u64,
) -> Value {
    match stream.delete_message(sequence).await {
        Ok(deleted) => json!({"ok": true, "deleted": deleted}),
        Err(error) => json!({"ok": false, "error": error.to_string()}),
    }
}

async fn s103_delete_request_outcome(client: &async_nats::Client, payload: &[u8]) -> Value {
    match client
        .request(
            "$JS.API.STREAM.MSG.DELETE.S103".to_owned(),
            Bytes::copy_from_slice(payload),
        )
        .await
    {
        Ok(response) => serde_json::from_slice(&response.payload).unwrap_or_else(|error| {
            json!({
                "decode_error": error.to_string(),
                "raw": String::from_utf8_lossy(&response.payload),
            })
        }),
        Err(error) => json!({"transport_error": error.to_string()}),
    }
}

async fn s103_stream_state(stream: &mut async_nats::jetstream::stream::Stream) -> Value {
    let info = stream
        .info()
        .await
        .expect("official async-nats S103 stream info");
    json!({
        "messages": info.state.messages,
        "first_seq": info.state.first_sequence,
        "last_seq": info.state.last_sequence,
    })
}

async fn s104_message_outcome<F, E>(future: F) -> Value
where
    F: std::future::Future<Output = Result<async_nats::jetstream::message::StreamMessage, E>>,
    E: std::fmt::Display,
{
    match future.await {
        Ok(message) => json!({
            "ok": true,
            "seq": message.sequence,
            "subject": message.subject.as_str(),
            "payload": String::from_utf8_lossy(&message.payload),
            "keep": message.headers.get("X-Keep").map(|value| value.as_str().to_owned()),
        }),
        Err(error) => json!({"ok": false, "error": error.to_string()}),
    }
}

async fn s104_get_request_outcome(client: &async_nats::Client, payload: &[u8]) -> Value {
    match client
        .request(
            "$JS.API.STREAM.MSG.GET.S104".to_owned(),
            Bytes::copy_from_slice(payload),
        )
        .await
    {
        Ok(response) => {
            let mut value: Value =
                serde_json::from_slice(&response.payload).unwrap_or_else(|error| {
                    json!({
                        "decode_error": error.to_string(),
                        "raw": String::from_utf8_lossy(&response.payload),
                    })
                });
            if let Some(message) = value.get_mut("message").and_then(Value::as_object_mut) {
                message.remove("time");
            }
            value
        }
        Err(error) => json!({"transport_error": error.to_string()}),
    }
}

async fn s105_purge_request_outcome(client: &async_nats::Client, payload: &[u8]) -> Value {
    match client
        .request(
            "$JS.API.STREAM.PURGE.S105".to_owned(),
            Bytes::copy_from_slice(payload),
        )
        .await
    {
        Ok(response) => serde_json::from_slice(&response.payload).unwrap_or_else(|error| {
            json!({
                "decode_error": error.to_string(),
                "raw": String::from_utf8_lossy(&response.payload),
            })
        }),
        Err(error) => json!({"transport_error": error.to_string()}),
    }
}

async fn s106_page_request_outcome(
    client: &async_nats::Client,
    endpoint: &str,
    payload: &[u8],
) -> Value {
    match client
        .request(
            format!("$JS.API.{endpoint}"),
            Bytes::copy_from_slice(payload),
        )
        .await
    {
        Ok(response) => serde_json::from_slice(&response.payload).unwrap_or_else(|error| {
            json!({
                "decode_error": error.to_string(),
                "raw": String::from_utf8_lossy(&response.payload),
            })
        }),
        Err(error) => json!({"transport_error": error.to_string()}),
    }
}

fn s106_list_summary(value: Value) -> Value {
    if value.get("error").is_some() {
        return value;
    }
    let names: Vec<Value> = value
        .get("streams")
        .and_then(Value::as_array)
        .map(|streams| {
            streams
                .iter()
                .filter_map(|stream| stream["config"]["name"].as_str().map(Value::from))
                .collect()
        })
        .unwrap_or_default();
    json!({
        "type": value["type"],
        "total": value["total"],
        "offset": value["offset"],
        "limit": value["limit"],
        "names": names,
    })
}

async fn s107_consumer_request_outcome(
    client: &async_nats::Client,
    endpoint: &str,
    payload: &[u8],
) -> Value {
    match client
        .request(
            format!("$JS.API.{endpoint}"),
            Bytes::copy_from_slice(payload),
        )
        .await
    {
        Ok(response) => serde_json::from_slice(&response.payload).unwrap_or_else(|error| {
            json!({
                "decode_error": error.to_string(),
                "raw": String::from_utf8_lossy(&response.payload),
            })
        }),
        Err(error) => json!({"transport_error": error.to_string()}),
    }
}

fn s107_consumer_list_summary(value: Value) -> Value {
    if value.get("error").is_some() {
        return value;
    }
    let names: Vec<Value> = value
        .get("consumers")
        .and_then(Value::as_array)
        .map(|consumers| {
            consumers
                .iter()
                .filter_map(|consumer| {
                    consumer["config"]["durable_name"]
                        .as_str()
                        .or_else(|| consumer["name"].as_str())
                        .map(Value::from)
                })
                .collect()
        })
        .unwrap_or_default();
    json!({
        "type": value["type"],
        "total": value["total"],
        "offset": value["offset"],
        "limit": value["limit"],
        "names": names,
    })
}

fn s108_consumer_info_summary(value: Value) -> Value {
    if value.get("error").is_some() {
        return value;
    }
    json!({
        "type": value["type"],
        "name": value["name"],
        "stream_name": value["stream_name"],
        "durable": value["config"]["durable_name"],
    })
}

async fn s109_direct_get_outcome(
    client: &async_nats::Client,
    subject: &str,
    payload: &str,
) -> Value {
    match tokio::time::timeout(
        Duration::from_secs(3),
        client.request(
            subject.to_owned(),
            Bytes::copy_from_slice(payload.as_bytes()),
        ),
    )
    .await
    {
        Err(_) => json!({"timeout": true}),
        Ok(Err(error)) => json!({"request_error": error.kind().to_string()}),
        Ok(Ok(message)) => {
            let status = message.status.as_ref().map(|status| status.to_string());
            let description = message.description.clone();
            let has_headers = message.headers.is_some();
            let header = |name: &str| {
                message
                    .headers
                    .as_ref()
                    .and_then(|headers| headers.get(name))
                    .map(|value| value.as_str().to_owned())
            };
            json!({
                "status": status,
                "description": description,
                "payload": String::from_utf8_lossy(&message.payload),
                "has_headers": has_headers,
                "nats_stream": header("Nats-Stream"),
                "nats_subject": header("Nats-Subject"),
                "nats_sequence": header("Nats-Sequence"),
                "x_s109": header("X-S109"),
            })
        }
    }
}

async fn s110_stream_info_outcome(
    client: &async_nats::Client,
    subject: &str,
    payload: &str,
) -> Value {
    match tokio::time::timeout(
        Duration::from_secs(3),
        client.request(
            subject.to_owned(),
            Bytes::copy_from_slice(payload.as_bytes()),
        ),
    )
    .await
    {
        Err(_) => json!({"timeout": true}),
        Ok(Err(error)) => json!({"request_error": error.kind().to_string()}),
        Ok(Ok(message)) => {
            let value: Value = serde_json::from_slice(&message.payload).unwrap_or(Value::Null);
            if value.get("error").is_some() {
                json!({
                    "type": value["type"],
                    "error": value["error"],
                    "total": value["total"],
                    "offset": value["offset"],
                    "limit": value["limit"],
                })
            } else {
                json!({
                    "type": value["type"],
                    "total": value["total"],
                    "offset": value["offset"],
                    "limit": value["limit"],
                    "state": {
                        "messages": value["state"]["messages"],
                        "first_seq": value["state"]["first_seq"],
                        "last_seq": value["state"]["last_seq"],
                        "num_subjects": value["state"]["num_subjects"],
                        "num_deleted": value["state"]["num_deleted"],
                        "subjects": value["state"]["subjects"],
                        "deleted": value["state"]["deleted"],
                    },
                })
            }
        }
    }
}

async fn s111_direct_get_frames(
    client: &async_nats::Client,
    subject: &'static str,
    payload: &str,
) -> Vec<Value> {
    let inbox = client.new_inbox();
    let mut replies = client
        .subscribe(inbox.clone())
        .await
        .expect("official async-nats S111 subscribe inbox");
    client
        .flush()
        .await
        .expect("official async-nats S111 flush inbox");
    client
        .publish_with_reply(subject, inbox, Bytes::copy_from_slice(payload.as_bytes()))
        .await
        .expect("official async-nats S111 publish direct get batch");
    client
        .flush()
        .await
        .expect("official async-nats S111 flush request");

    let mut frames = Vec::new();
    for _ in 0..32 {
        let message = match tokio::time::timeout(Duration::from_secs(2), replies.next()).await {
            Err(_) => {
                frames.push(json!({"timeout": true}));
                break;
            }
            Ok(None) => break,
            Ok(Some(message)) => message,
        };
        let status = message.status.as_ref().map(|status| status.to_string());
        let description = message.description.clone();
        let has_headers = message.headers.is_some();
        let header = |name: &str| {
            message
                .headers
                .as_ref()
                .and_then(|headers| headers.get(name))
                .map(|value| value.as_str().to_owned())
        };
        let terminal = status.as_deref().is_some_and(|status| {
            status == "204" || status.starts_with('4') || status.starts_with('5')
        });
        frames.push(json!({
            "status": status,
            "description": description,
            "payload": String::from_utf8_lossy(&message.payload),
            "has_headers": has_headers,
            "nats_stream": header("Nats-Stream"),
            "nats_subject": header("Nats-Subject"),
            "nats_sequence": header("Nats-Sequence"),
            "nats_num_pending": header("Nats-Num-Pending"),
            "nats_last_sequence": header("Nats-Last-Sequence"),
            "nats_up_to_sequence": header("Nats-UpTo-Sequence"),
            "x_s111": header("X-S111"),
        }));
        if terminal {
            break;
        }
    }
    frames
}

async fn s112_message_time(client: &async_nats::Client, stream_name: &str, seq: u64) -> String {
    let subject = format!("$JS.API.STREAM.MSG.GET.{stream_name}");
    let payload = json!({"seq": seq}).to_string();
    let response = client
        .request(subject, Bytes::copy_from_slice(payload.as_bytes()))
        .await
        .expect("official async-nats S112 message get");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S112 message get JSON");
    value["message"]["time"]
        .as_str()
        .expect("official async-nats S112 message time")
        .to_owned()
}

async fn s114_pause_outcome(
    client: &async_nats::Client,
    stream: &str,
    consumer: &str,
    payload: &str,
) -> Value {
    let subject = format!("$JS.API.CONSUMER.PAUSE.{stream}.{consumer}");
    let response = client
        .request(subject, Bytes::copy_from_slice(payload.as_bytes()))
        .await
        .expect("official async-nats S114 pause request");
    let value: Value =
        serde_json::from_slice(&response.payload).expect("official async-nats S114 pause JSON");
    json!({
        "type": value["type"],
        "error": value["error"],
        "paused": value["paused"],
        "pause_until": value["pause_until"],
        "pause_remaining_present": value.get("pause_remaining").is_some(),
    })
}

async fn s114_consumer_info_outcome(
    client: &async_nats::Client,
    stream: &str,
    consumer: &str,
) -> Value {
    let subject = format!("$JS.API.CONSUMER.INFO.{stream}.{consumer}");
    let response = client
        .request(subject, Bytes::new())
        .await
        .expect("official async-nats S114 consumer info");
    let value: Value =
        serde_json::from_slice(&response.payload).expect("official async-nats S114 info JSON");
    json!({
        "type": value["type"],
        "name": value["name"],
        "stream_name": value["stream_name"],
        "config_pause_until": value["config"]["pause_until"],
        "paused": value["paused"],
        "paused_present": value.get("paused").is_some(),
        "pause_remaining_present": value.get("pause_remaining").is_some(),
    })
}

async fn s95_expected_headers_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s95-expect")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S95 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S95".to_owned(),
            subjects: vec!["s95.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S95 create stream");
    let initial = js_publish_outcome(&jetstream, "s95.a", None, b"one").await;
    let expected_stream_ok = js_expected_publish_outcome(
        &jetstream,
        "s95.a",
        async_nats::jetstream::message::PublishMessage::build()
            .expected_stream("S95")
            .payload(Bytes::from_static(b"two")),
    )
    .await;
    let expected_stream_wrong = js_expected_publish_outcome(
        &jetstream,
        "s95.a",
        async_nats::jetstream::message::PublishMessage::build()
            .expected_stream("OTHER")
            .payload(Bytes::from_static(b"bad")),
    )
    .await;
    let expected_last_seq_ok = js_expected_publish_outcome(
        &jetstream,
        "s95.a",
        async_nats::jetstream::message::PublishMessage::build()
            .expected_last_sequence(2)
            .payload(Bytes::from_static(b"three")),
    )
    .await;
    let expected_last_seq_wrong = js_expected_publish_outcome(
        &jetstream,
        "s95.a",
        async_nats::jetstream::message::PublishMessage::build()
            .expected_last_sequence(2)
            .payload(Bytes::from_static(b"bad2")),
    )
    .await;
    let info = stream
        .info()
        .await
        .expect("official async-nats S95 stream info");
    vec![json!({
        "event": "expected_stream_and_last_sequence",
        "initial": initial,
        "expected_stream_ok": expected_stream_ok,
        "expected_stream_wrong": expected_stream_wrong,
        "expected_last_seq_ok": expected_last_seq_ok,
        "expected_last_seq_wrong": expected_last_seq_wrong,
        "state": {
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        },
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_expected_stream_and_last_sequence_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-expected-headers-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S95 expected headers server");
    let candidate_events = s95_expected_headers_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;
    assert_eq!(candidate_events[0]["initial"]["seq"], json!(1));
    assert_eq!(candidate_events[0]["expected_stream_ok"]["seq"], json!(2));
    assert_eq!(
        candidate_events[0]["expected_stream_wrong"]["ok"],
        json!(false)
    );
    let stream_error = candidate_events[0]["expected_stream_wrong"]["error"]
        .as_str()
        .unwrap();
    assert!(
        stream_error.contains("expected stream does not match") && stream_error.contains("10060"),
        "unexpected S95 expected_stream error: {stream_error}"
    );
    assert_eq!(candidate_events[0]["expected_last_seq_ok"]["seq"], json!(3));
    assert_eq!(
        candidate_events[0]["expected_last_seq_wrong"]["ok"],
        json!(false)
    );
    let sequence_error = candidate_events[0]["expected_last_seq_wrong"]["error"]
        .as_str()
        .unwrap();
    assert!(
        sequence_error.contains("wrong last sequence: 3") && sequence_error.contains("10071"),
        "unexpected S95 expected_last_sequence error: {sequence_error}"
    );
    assert_eq!(
        candidate_events[0]["state"],
        json!({"messages": 3, "first_seq": 1, "last_seq": 3})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S95");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s95_expected_headers_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate expected-stream/last-sequence checks differ from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping expected-header reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s96_expected_msg_id_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s96-expect-id")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S96 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S96".to_owned(),
            subjects: vec!["s96.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S96 create stream");
    let initial = js_expected_publish_outcome(
        &jetstream,
        "s96.a",
        async_nats::jetstream::message::PublishMessage::build()
            .message_id("id-1")
            .payload(Bytes::from_static(b"one")),
    )
    .await;
    let msg_id_ok = js_expected_publish_outcome(
        &jetstream,
        "s96.a",
        async_nats::jetstream::message::PublishMessage::build()
            .expected_last_message_id("id-1")
            .message_id("id-2")
            .payload(Bytes::from_static(b"two")),
    )
    .await;
    let msg_id_wrong = js_expected_publish_outcome(
        &jetstream,
        "s96.a",
        async_nats::jetstream::message::PublishMessage::build()
            .expected_last_message_id("id-1")
            .payload(Bytes::from_static(b"bad")),
    )
    .await;
    let msg_id_ok_after_wrong = js_expected_publish_outcome(
        &jetstream,
        "s96.a",
        async_nats::jetstream::message::PublishMessage::build()
            .expected_last_message_id("id-2")
            .payload(Bytes::from_static(b"three")),
    )
    .await;
    let msg_id_wrong_empty = js_expected_publish_outcome(
        &jetstream,
        "s96.a",
        async_nats::jetstream::message::PublishMessage::build()
            .expected_last_message_id("id-2")
            .payload(Bytes::from_static(b"bad2")),
    )
    .await;
    let state_after_msg_ids = {
        let info = stream
            .info()
            .await
            .expect("official async-nats S96 stream info after msg id tests");
        json!({
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        })
    };

    let mut mismatch_headers = async_nats::HeaderMap::new();
    mismatch_headers.insert("Nats-Expected-Last-Subject-Sequence", "0");
    client
        .publish_with_headers(
            "s96.a".to_owned(),
            mismatch_headers,
            Bytes::from_static(b"no-reply-bad"),
        )
        .await
        .expect("official async-nats S96 no-reply mismatch publish");
    client
        .flush()
        .await
        .expect("official async-nats S96 flush mismatch");
    let state_after_no_reply_mismatch = {
        let info = stream
            .info()
            .await
            .expect("official async-nats S96 stream info after no-reply mismatch");
        json!({
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        })
    };

    let mut match_headers = async_nats::HeaderMap::new();
    match_headers.insert("Nats-Expected-Last-Subject-Sequence", "3");
    client
        .publish_with_headers(
            "s96.a".to_owned(),
            match_headers,
            Bytes::from_static(b"four"),
        )
        .await
        .expect("official async-nats S96 no-reply match publish");
    client
        .flush()
        .await
        .expect("official async-nats S96 flush match");
    // The no-reply publish above is flushed on the wire, but the reference
    // server can apply the JetStream publish asynchronously with respect to a
    // following INFO request on the same connection. Poll until the accepted
    // message is visible so state_final does not race the ingest path.
    let state_final = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let info = stream
                .info()
                .await
                .expect("official async-nats S96 stream info final");
            if info.state.messages >= 4 || tokio::time::Instant::now() >= deadline {
                break json!({
                    "messages": info.state.messages,
                    "first_seq": info.state.first_sequence,
                    "last_seq": info.state.last_sequence,
                });
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    vec![json!({
        "event": "expected_last_msg_id_and_no_reply_subject_sequence",
        "initial": initial,
        "msg_id_ok": msg_id_ok,
        "msg_id_wrong": msg_id_wrong,
        "msg_id_ok_after_wrong": msg_id_ok_after_wrong,
        "msg_id_wrong_empty": msg_id_wrong_empty,
        "state_after_msg_ids": state_after_msg_ids,
        "state_after_no_reply_mismatch": state_after_no_reply_mismatch,
        "state_final": state_final,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_expected_last_msg_id_and_no_reply_subject_sequence_match_reference_nats_server()
{
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-expected-msg-id-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S96 expected msg id server");
    let candidate_events = s96_expected_msg_id_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;
    assert_eq!(candidate_events[0]["initial"]["seq"], json!(1));
    assert_eq!(candidate_events[0]["msg_id_ok"]["seq"], json!(2));
    assert_eq!(candidate_events[0]["msg_id_wrong"]["ok"], json!(false));
    let id_error = candidate_events[0]["msg_id_wrong"]["error"]
        .as_str()
        .unwrap();
    assert!(
        id_error.contains("wrong last msg ID: id-2") && id_error.contains("10070"),
        "unexpected S96 expected_last_msg_id error: {id_error}"
    );
    assert_eq!(
        candidate_events[0]["msg_id_ok_after_wrong"]["seq"],
        json!(3)
    );
    assert_eq!(
        candidate_events[0]["msg_id_wrong_empty"]["ok"],
        json!(false)
    );
    let empty_id_error = candidate_events[0]["msg_id_wrong_empty"]["error"]
        .as_str()
        .unwrap();
    assert!(
        empty_id_error.contains("wrong last msg ID:") && empty_id_error.contains("10070"),
        "unexpected S96 empty-last-id error: {empty_id_error}"
    );
    assert_eq!(
        candidate_events[0]["state_after_msg_ids"],
        json!({"messages": 3, "first_seq": 1, "last_seq": 3})
    );
    assert_eq!(
        candidate_events[0]["state_after_no_reply_mismatch"],
        json!({"messages": 3, "first_seq": 1, "last_seq": 3})
    );
    assert_eq!(
        candidate_events[0]["state_final"],
        json!({"messages": 4, "first_seq": 1, "last_seq": 4})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S96");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s96_expected_msg_id_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate expected last msg id / no-reply subject sequence checks differ from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S96 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s97_expected_subject_override_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s97-expect-subject")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S97 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S97".to_owned(),
            subjects: vec!["s97.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S97 create stream");
    let a1 = js_expected_publish_outcome(
        &jetstream,
        "s97.a",
        async_nats::jetstream::message::PublishMessage::build().payload(Bytes::from_static(b"a1")),
    )
    .await;
    let b1 = js_expected_publish_outcome(
        &jetstream,
        "s97.b",
        async_nats::jetstream::message::PublishMessage::build().payload(Bytes::from_static(b"b1")),
    )
    .await;
    let a2 = js_expected_publish_outcome(
        &jetstream,
        "s97.a",
        async_nats::jetstream::message::PublishMessage::build().payload(Bytes::from_static(b"a2")),
    )
    .await;
    let override_wrong = js_expected_publish_outcome(
        &jetstream,
        "s97.a",
        async_nats::jetstream::message::PublishMessage::build()
            .expected_last_subject_sequence(3)
            .header("Nats-Expected-Last-Subject-Sequence-Subject", "s97.b")
            .payload(Bytes::from_static(b"override-bad")),
    )
    .await;
    let override_ok = js_expected_publish_outcome(
        &jetstream,
        "s97.a",
        async_nats::jetstream::message::PublishMessage::build()
            .expected_last_subject_sequence(2)
            .header("Nats-Expected-Last-Subject-Sequence-Subject", "s97.b")
            .payload(Bytes::from_static(b"override-ok")),
    )
    .await;
    let subj_only = js_expected_publish_outcome(
        &jetstream,
        "s97.b",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Expected-Last-Subject-Sequence-Subject", "s97.a")
            .payload(Bytes::from_static(b"missing-seq")),
    )
    .await;
    let missing_subject = js_expected_publish_outcome(
        &jetstream,
        "s97.b",
        async_nats::jetstream::message::PublishMessage::build()
            .expected_last_subject_sequence(1)
            .header("Nats-Expected-Last-Subject-Sequence-Subject", "s97.c")
            .payload(Bytes::from_static(b"missing-subject")),
    )
    .await;
    let info = stream
        .info()
        .await
        .expect("official async-nats S97 stream info");
    vec![json!({
        "event": "expected_subject_sequence_override",
        "a1": a1,
        "b1": b1,
        "a2": a2,
        "override_wrong": override_wrong,
        "override_ok": override_ok,
        "subj_only": subj_only,
        "missing_subject": missing_subject,
        "state": {
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        },
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_expected_subject_sequence_override_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-expected-subject-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S97 expected subject override server");
    let candidate_events = s97_expected_subject_override_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;
    assert_eq!(candidate_events[0]["a1"]["seq"], json!(1));
    assert_eq!(candidate_events[0]["b1"]["seq"], json!(2));
    assert_eq!(candidate_events[0]["a2"]["seq"], json!(3));
    assert_eq!(candidate_events[0]["override_wrong"]["ok"], json!(false));
    let override_error = candidate_events[0]["override_wrong"]["error"]
        .as_str()
        .unwrap();
    assert!(
        override_error.contains("wrong last sequence: 2") && override_error.contains("10071"),
        "unexpected S97 override error: {override_error}"
    );
    assert_eq!(candidate_events[0]["override_ok"]["seq"], json!(4));
    assert_eq!(candidate_events[0]["subj_only"]["ok"], json!(false));
    let subj_only_error = candidate_events[0]["subj_only"]["error"].as_str().unwrap();
    assert!(
        subj_only_error.contains("missing sequence for expected last sequence per subject")
            && subj_only_error.contains("10193"),
        "unexpected S97 subj-only error: {subj_only_error}"
    );
    assert_eq!(candidate_events[0]["missing_subject"]["ok"], json!(false));
    let missing_subject_error = candidate_events[0]["missing_subject"]["error"]
        .as_str()
        .unwrap();
    assert!(
        missing_subject_error.contains("wrong last sequence: 0")
            && missing_subject_error.contains("10071"),
        "unexpected S97 missing subject error: {missing_subject_error}"
    );
    assert_eq!(
        candidate_events[0]["state"],
        json!({"messages": 4, "first_seq": 1, "last_seq": 4})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S97");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s97_expected_subject_override_scenario(reference_tcp_port, reference_monitor_port)
                .await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate expected last subject sequence override differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S97 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn raw_hpub_js_ack(port: u16, subject: &str, header_block: &[u8], payload: &[u8]) -> Value {
    let (mut stream, _info) = raw_tcp_ready(port).await;
    let reply = "_INBOX.s98.ack";
    let connect = "CONNECT {\"verbose\":false,\"pedantic\":false,\"name\":\"s98-hpub\",\"lang\":\"rust\",\"version\":\"0.53.0\",\"protocol\":1,\"echo\":true,\"headers\":true,\"no_responders\":true}\r\n";
    stream
        .write_all(format!("{connect}SUB {reply} 1\r\n").as_bytes())
        .await
        .unwrap();
    let total = header_block.len() + payload.len();
    stream
        .write_all(format!("HPUB {subject} {reply} {} {total}\r\n", header_block.len()).as_bytes())
        .await
        .unwrap();
    stream.write_all(header_block).await.unwrap();
    stream.write_all(payload).await.unwrap();
    stream.write_all(b"\r\n").await.unwrap();
    stream.flush().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        let mut line = Vec::new();
        loop {
            let byte = stream.read_u8().await.unwrap();
            line.push(byte);
            if line.ends_with(b"\r\n") {
                break;
            }
        }
        let line = String::from_utf8_lossy(&line).into_owned();
        assert!(line.starts_with("MSG "), "unexpected S98 ack line: {line}");
        let size: usize = line
            .split_whitespace()
            .last()
            .unwrap()
            .parse()
            .expect("S98 ack size");
        let mut body = vec![0u8; size + 2];
        stream.read_exact(&mut body).await.unwrap();
        serde_json::from_slice(&body[..size]).expect("S98 PubAck JSON")
    })
    .await
    .expect("S98 HPUB ack timeout")
}

async fn s98_status_header_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s98-status")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S98 client connects");
    let mut core = client
        .subscribe("s98.>")
        .await
        .expect("official async-nats S98 core subscription");
    client.flush().await.expect("S98 flush subscription");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S98".to_owned(),
            subjects: vec!["s98.>".to_owned()],
            max_message_size: 24,
            allow_direct: true,
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S98 create stream");
    let status_headers = b"NATS/1.0 200 OK\r\nX-Keep: v\r\n\r\n";
    let first_ack = raw_hpub_js_ack(tcp_port, "s98.status", status_headers, &[]).await;
    let core_first = tokio::time::timeout(Duration::from_secs(3), core.next())
        .await
        .expect("S98 first core message timeout")
        .expect("S98 first core message");
    let core_first_status = core_first.status.map(|status| status.to_string());
    let core_first_description = core_first.description.clone();
    let core_first_keep = core_first
        .headers
        .as_ref()
        .and_then(|headers| headers.get("X-Keep"))
        .map(|value| value.as_str().to_owned());
    let first_seq = first_ack["seq"].as_u64().unwrap_or(0);
    let stored_first = stream
        .direct_get(first_seq)
        .await
        .expect("official async-nats S98 direct get first");
    let stored_first_keep = stored_first
        .headers
        .get("X-Keep")
        .map(|value| value.as_str().to_owned());

    let status_only = b"NATS/1.0 200 OK\r\n\r\n";
    let second_ack = raw_hpub_js_ack(tcp_port, "s98.only", status_only, &[]).await;
    let core_second = tokio::time::timeout(Duration::from_secs(3), core.next())
        .await
        .expect("S98 second core message timeout")
        .expect("S98 second core message");
    let core_second_status = core_second.status.map(|status| status.to_string());
    let core_second_description = core_second.description.clone();
    let core_second_keep = core_second
        .headers
        .as_ref()
        .and_then(|headers| headers.get("X-Keep"))
        .map(|value| value.as_str().to_owned());
    let second_seq = second_ack["seq"].as_u64().unwrap_or(0);
    let stored_second = stream
        .direct_get(second_seq)
        .await
        .expect("official async-nats S98 direct get second");
    let stored_second_keep = stored_second
        .headers
        .get("X-Keep")
        .map(|value| value.as_str().to_owned());
    let info = stream
        .info()
        .await
        .expect("official async-nats S98 stream info");
    vec![json!({
        "event": "status_header_normalized",
        "max_msg_size": 24,
        "first_ack": first_ack,
        "core_first_status": core_first_status,
        "core_first_description": core_first_description,
        "core_first_keep": core_first_keep,
        "stored_first_keep": stored_first_keep,
        "second_ack": second_ack,
        "core_second_status": core_second_status,
        "core_second_description": core_second_description,
        "core_second_keep": core_second_keep,
        "stored_second_keep": stored_second_keep,
        "state": {
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        },
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_status_header_normalization_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-status-header-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S98 status header server");
    let candidate_events = s98_status_header_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;
    assert_eq!(candidate_events[0]["first_ack"]["seq"], json!(1));
    assert_eq!(candidate_events[0]["core_first_status"], json!("200"));
    assert_eq!(candidate_events[0]["core_first_description"], json!("OK"));
    assert_eq!(candidate_events[0]["core_first_keep"], json!("v"));
    assert_eq!(candidate_events[0]["stored_first_keep"], json!("v"));
    assert_eq!(candidate_events[0]["second_ack"]["seq"], json!(2));
    assert_eq!(candidate_events[0]["core_second_status"], json!("200"));
    assert_eq!(candidate_events[0]["core_second_description"], json!("OK"));
    assert_eq!(candidate_events[0]["core_second_keep"], Value::Null);
    assert_eq!(candidate_events[0]["stored_second_keep"], Value::Null);
    assert_eq!(
        candidate_events[0]["state"],
        json!({"messages": 2, "first_seq": 1, "last_seq": 2})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S98");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s98_status_header_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate JetStream status header normalization differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S98 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s99_rollup_case_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s99-rollup")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S99 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S99".to_owned(),
            subjects: vec!["s99.>".to_owned()],
            allow_rollup: true,
            allow_direct: true,
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S99 create stream");
    let a1 = js_expected_publish_outcome(
        &jetstream,
        "s99.a",
        async_nats::jetstream::message::PublishMessage::build().payload(Bytes::from_static(b"a1")),
    )
    .await;
    let b1 = js_expected_publish_outcome(
        &jetstream,
        "s99.b",
        async_nats::jetstream::message::PublishMessage::build().payload(Bytes::from_static(b"b1")),
    )
    .await;
    let a2 = js_expected_publish_outcome(
        &jetstream,
        "s99.a",
        async_nats::jetstream::message::PublishMessage::build().payload(Bytes::from_static(b"a2")),
    )
    .await;
    let sub_upper = js_expected_publish_outcome(
        &jetstream,
        "s99.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Rollup", "SUB")
            .payload(Bytes::from_static(b"a3")),
    )
    .await;
    let state_after_sub = {
        let info = stream
            .info()
            .await
            .expect("official async-nats S99 info after SUB");
        json!({
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        })
    };
    let all_upper = js_expected_publish_outcome(
        &jetstream,
        "s99.b",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Rollup", "ALL")
            .payload(Bytes::from_static(b"b2")),
    )
    .await;
    let state_after_all = {
        let info = stream
            .info()
            .await
            .expect("official async-nats S99 info after ALL");
        json!({
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        })
    };
    let invalid_upper = js_expected_publish_outcome(
        &jetstream,
        "s99.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Rollup", "BOGUS")
            .payload(Bytes::from_static(b"bad")),
    )
    .await;
    let state_final = {
        let info = stream
            .info()
            .await
            .expect("official async-nats S99 info final");
        json!({
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        })
    };
    vec![json!({
        "event": "rollup_header_case_normalization",
        "a1": a1,
        "b1": b1,
        "a2": a2,
        "sub_upper": sub_upper,
        "state_after_sub": state_after_sub,
        "all_upper": all_upper,
        "state_after_all": state_after_all,
        "invalid_upper": invalid_upper,
        "state_final": state_final,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_rollup_header_case_normalization_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-rollup-case-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S99 rollup case server");
    let candidate_events = s99_rollup_case_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;
    assert_eq!(candidate_events[0]["a1"]["seq"], json!(1));
    assert_eq!(candidate_events[0]["b1"]["seq"], json!(2));
    assert_eq!(candidate_events[0]["a2"]["seq"], json!(3));
    assert_eq!(candidate_events[0]["sub_upper"]["seq"], json!(4));
    assert_eq!(
        candidate_events[0]["state_after_sub"],
        json!({"messages": 2, "first_seq": 2, "last_seq": 4})
    );
    assert_eq!(candidate_events[0]["all_upper"]["seq"], json!(5));
    assert_eq!(
        candidate_events[0]["state_after_all"],
        json!({"messages": 1, "first_seq": 5, "last_seq": 5})
    );
    assert_eq!(candidate_events[0]["invalid_upper"]["ok"], json!(false));
    let invalid_error = candidate_events[0]["invalid_upper"]["error"]
        .as_str()
        .unwrap();
    assert!(
        invalid_error.contains("rollup value invalid: \"bogus\"")
            && invalid_error.contains("10111"),
        "unexpected S99 rollup error: {invalid_error}"
    );
    assert_eq!(
        candidate_events[0]["state_final"],
        json!({"messages": 1, "first_seq": 5, "last_seq": 5})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S99");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s99_rollup_case_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate rollup header case normalization differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S99 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s100_reserved_header_parsing_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s100-header-parse")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S100 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S100".to_owned(),
            subjects: vec!["s100.>".to_owned()],
            allow_rollup: true,
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S100 create stream");
    let lowercase_expected_stream = js_expected_publish_outcome(
        &jetstream,
        "s100.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("nats-expected-stream", "OTHER")
            .payload(Bytes::from_static(b"a")),
    )
    .await;
    let state_after_lowercase = {
        let info = stream
            .info()
            .await
            .expect("official async-nats S100 info after lowercase key");
        json!({
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        })
    };
    let trailing_space_expected_stream = js_expected_publish_outcome(
        &jetstream,
        "s100.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Expected-Stream", "S100 ")
            .payload(Bytes::from_static(b"b")),
    )
    .await;
    let trailing_space_expected_last_seq = js_expected_publish_outcome(
        &jetstream,
        "s100.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Expected-Last-Sequence", "1 ")
            .payload(Bytes::from_static(b"c")),
    )
    .await;
    let state_after_trailing = {
        let info = stream
            .info()
            .await
            .expect("official async-nats S100 info after trailing spaces");
        json!({
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        })
    };
    let canonical_expected_stream = js_expected_publish_outcome(
        &jetstream,
        "s100.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Expected-Stream", "S100")
            .payload(Bytes::from_static(b"ok")),
    )
    .await;
    let state_after_canonical = {
        let info = stream
            .info()
            .await
            .expect("official async-nats S100 info after canonical header");
        json!({
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        })
    };
    let lowercase_rollup = js_expected_publish_outcome(
        &jetstream,
        "s100.b",
        async_nats::jetstream::message::PublishMessage::build()
            .header("nats-rollup", "ALL")
            .payload(Bytes::from_static(b"no-rollup")),
    )
    .await;
    let state_final = {
        let info = stream
            .info()
            .await
            .expect("official async-nats S100 info final");
        json!({
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        })
    };
    vec![json!({
        "event": "reserved_header_value_parsing",
        "lowercase_expected_stream": lowercase_expected_stream,
        "state_after_lowercase": state_after_lowercase,
        "trailing_space_expected_stream": trailing_space_expected_stream,
        "trailing_space_expected_last_seq": trailing_space_expected_last_seq,
        "state_after_trailing": state_after_trailing,
        "canonical_expected_stream": canonical_expected_stream,
        "state_after_canonical": state_after_canonical,
        "lowercase_rollup": lowercase_rollup,
        "state_final": state_final,
    })]
}

async fn s101_message_counter_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s101-counter")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S101 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut disabled_stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S101D".to_owned(),
            subjects: vec!["s101d.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S101 create disabled counter stream");
    let disabled_normal = js_counter_publish_outcome(
        &jetstream,
        "s101d.a",
        async_nats::jetstream::message::PublishMessage::build(),
    )
    .await;
    let disabled_increment = js_counter_publish_outcome(
        &jetstream,
        "s101d.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-Incr", "1"),
    )
    .await;
    let disabled_increment_payload = js_counter_publish_outcome(
        &jetstream,
        "s101d.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Incr", "1")
            .payload(Bytes::from_static(b"data")),
    )
    .await;
    let disabled_state = {
        let info = disabled_stream
            .info()
            .await
            .expect("official async-nats S101 disabled stream info");
        json!({
            "messages": info.state.messages,
            "last_seq": info.state.last_sequence,
        })
    };

    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S101".to_owned(),
            subjects: vec!["s101.>".to_owned()],
            allow_message_counter: true,
            allow_direct: true,
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S101 create counter stream");
    let missing = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build(),
    )
    .await;
    let missing_with_payload = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build()
            .payload(Bytes::from_static(b"data")),
    )
    .await;
    let invalid_increment = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-Incr", "bogus"),
    )
    .await;
    let increment_payload = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Incr", "1")
            .payload(Bytes::from_static(b"data")),
    )
    .await;
    let incompatible_expected_stream = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Incr", "1")
            .header("Nats-Expected-Stream", "S101"),
    )
    .await;
    let incompatible_expected_last_sequence = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Incr", "1")
            .header("Nats-Expected-Last-Sequence", "0"),
    )
    .await;
    let incompatible_expected_last_msg_id = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Incr", "1")
            .header("Nats-Expected-Last-Msg-Id", "x"),
    )
    .await;
    let incompatible_expected_subject_sequence = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Incr", "1")
            .header("Nats-Expected-Last-Subject-Sequence", "0"),
    )
    .await;
    let incompatible_expected_subject_override = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Incr", "1")
            .header("Nats-Expected-Last-Subject-Sequence-Subject", "s101.a"),
    )
    .await;
    let incompatible_rollup = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Incr", "1")
            .header("Nats-Rollup", "SUB"),
    )
    .await;
    let state_after_errors = {
        let info = stream
            .info()
            .await
            .expect("official async-nats S101 info after rejected counters");
        json!({
            "messages": info.state.messages,
            "last_seq": info.state.last_sequence,
        })
    };
    let first = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-Incr", "1"),
    )
    .await;
    let second = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-Incr", "2"),
    )
    .await;
    let negative = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-Incr", "-3"),
    )
    .await;
    let reset = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-Incr", "1"),
    )
    .await;
    let zero = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-Incr", "-1"),
    )
    .await;
    let dedup_first = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Incr", "1")
            .header("Nats-Msg-Id", "s101-dedup"),
    )
    .await;
    let dedup_again = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Incr", "1")
            .header("Nats-Msg-Id", "s101-dedup"),
    )
    .await;
    let after_duplicate = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-Incr", "1"),
    )
    .await;
    let large_added = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-Incr", "123456789012345678901234567890"),
    )
    .await;
    let large_incremented = js_counter_publish_outcome(
        &jetstream,
        "s101.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-Incr", "1"),
    )
    .await;
    let stored_first = {
        let message = stream
            .direct_get(1)
            .await
            .expect("official async-nats S101 direct get first");
        json!({
            "seq": message.sequence,
            "subject": message.subject.as_str(),
            "payload": String::from_utf8_lossy(&message.payload),
            "incr": message.headers.get("Nats-Incr").map(|value| value.as_str().to_owned()),
        })
    };
    let stored_latest = {
        let message = stream
            .direct_get(9)
            .await
            .expect("official async-nats S101 direct get latest");
        json!({
            "seq": message.sequence,
            "subject": message.subject.as_str(),
            "payload": String::from_utf8_lossy(&message.payload),
            "incr": message.headers.get("Nats-Incr").map(|value| value.as_str().to_owned()),
        })
    };
    let state_final = {
        let info = stream
            .info()
            .await
            .expect("official async-nats S101 final stream info");
        json!({
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        })
    };
    vec![json!({
        "event": "message_counter",
        "disabled_normal": disabled_normal,
        "disabled_increment": disabled_increment,
        "disabled_increment_payload": disabled_increment_payload,
        "disabled_state": disabled_state,
        "missing": missing,
        "missing_with_payload": missing_with_payload,
        "invalid_increment": invalid_increment,
        "increment_payload": increment_payload,
        "incompatible_expected_stream": incompatible_expected_stream,
        "incompatible_expected_last_sequence": incompatible_expected_last_sequence,
        "incompatible_expected_last_msg_id": incompatible_expected_last_msg_id,
        "incompatible_expected_subject_sequence": incompatible_expected_subject_sequence,
        "incompatible_expected_subject_override": incompatible_expected_subject_override,
        "incompatible_rollup": incompatible_rollup,
        "state_after_errors": state_after_errors,
        "first": first,
        "second": second,
        "negative": negative,
        "reset": reset,
        "zero": zero,
        "dedup_first": dedup_first,
        "dedup_again": dedup_again,
        "after_duplicate": after_duplicate,
        "large_added": large_added,
        "large_incremented": large_incremented,
        "stored_first": stored_first,
        "stored_latest": stored_latest,
        "state_final": state_final,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_reserved_header_value_parsing_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-header-parsing-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S100 header parsing server");
    let candidate_events = s100_reserved_header_parsing_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;
    assert_eq!(
        candidate_events[0]["lowercase_expected_stream"]["seq"],
        json!(1)
    );
    assert_eq!(
        candidate_events[0]["state_after_lowercase"],
        json!({"messages": 1, "first_seq": 1, "last_seq": 1})
    );
    assert_eq!(
        candidate_events[0]["trailing_space_expected_stream"]["ok"],
        json!(false)
    );
    let trailing_stream_error = candidate_events[0]["trailing_space_expected_stream"]["error"]
        .as_str()
        .unwrap();
    assert!(
        trailing_stream_error.contains("expected stream does not match")
            && trailing_stream_error.contains("10060"),
        "unexpected S100 trailing-space stream error: {trailing_stream_error}"
    );
    assert_eq!(
        candidate_events[0]["trailing_space_expected_last_seq"]["ok"],
        json!(false)
    );
    let trailing_seq_error = candidate_events[0]["trailing_space_expected_last_seq"]["error"]
        .as_str()
        .unwrap();
    assert!(
        trailing_seq_error.contains("wrong last sequence: 1")
            && trailing_seq_error.contains("10071"),
        "unexpected S100 trailing-space sequence error: {trailing_seq_error}"
    );
    assert_eq!(
        candidate_events[0]["state_after_trailing"],
        json!({"messages": 1, "first_seq": 1, "last_seq": 1})
    );
    assert_eq!(
        candidate_events[0]["canonical_expected_stream"]["seq"],
        json!(2)
    );
    assert_eq!(
        candidate_events[0]["state_after_canonical"],
        json!({"messages": 2, "first_seq": 1, "last_seq": 2})
    );
    assert_eq!(candidate_events[0]["lowercase_rollup"]["seq"], json!(3));
    assert_eq!(
        candidate_events[0]["state_final"],
        json!({"messages": 3, "first_seq": 1, "last_seq": 3})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S100");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s100_reserved_header_parsing_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate reserved header parsing differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S100 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s102_message_ttl_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s102-ttl")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S102 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut disabled_stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S102D".to_owned(),
            subjects: vec!["s102d.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S102 create TTL-disabled stream");
    let disabled_normal = js_expected_publish_outcome(
        &jetstream,
        "s102d.a",
        async_nats::jetstream::message::PublishMessage::build().payload(Bytes::from_static(b"d0")),
    )
    .await;
    let disabled_duration = js_expected_publish_outcome(
        &jetstream,
        "s102d.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-TTL", "1s"),
    )
    .await;
    let disabled_never = js_expected_publish_outcome(
        &jetstream,
        "s102d.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-TTL", "NEVER"),
    )
    .await;
    let disabled_integer = js_expected_publish_outcome(
        &jetstream,
        "s102d.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-TTL", "1"),
    )
    .await;
    let disabled_short = js_expected_publish_outcome(
        &jetstream,
        "s102d.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-TTL", "500ms"),
    )
    .await;
    let disabled_invalid = js_expected_publish_outcome(
        &jetstream,
        "s102d.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-TTL", "something"),
    )
    .await;
    let disabled_zero = js_expected_publish_outcome(
        &jetstream,
        "s102d.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-TTL", "0"),
    )
    .await;
    let disabled_trailing_space = js_expected_publish_outcome(
        &jetstream,
        "s102d.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-TTL", "1s "),
    )
    .await;
    let disabled_zeroes = js_expected_publish_outcome(
        &jetstream,
        "s102d.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-TTL", "00")
            .payload(Bytes::from_static(b"d-zeroes")),
    )
    .await;
    let disabled_state = {
        let info = disabled_stream
            .info()
            .await
            .expect("official async-nats S102 disabled stream info");
        json!({
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        })
    };

    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S102".to_owned(),
            subjects: vec!["s102.>".to_owned()],
            allow_message_ttl: true,
            allow_direct: true,
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S102 create TTL-enabled stream");
    let short_ttl = js_expected_publish_outcome(
        &jetstream,
        "s102.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-TTL", "500ms"),
    )
    .await;
    let invalid_ttl = js_expected_publish_outcome(
        &jetstream,
        "s102.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-TTL", "something"),
    )
    .await;
    let zero_ttl = js_expected_publish_outcome(
        &jetstream,
        "s102.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-TTL", "0"),
    )
    .await;
    let negative_integer_ttl = js_expected_publish_outcome(
        &jetstream,
        "s102.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-TTL", "-1"),
    )
    .await;
    let negative_duration_ttl = js_expected_publish_outcome(
        &jetstream,
        "s102.a",
        async_nats::jetstream::message::PublishMessage::build().header("Nats-TTL", "-1s"),
    )
    .await;
    let state_after_errors = {
        let info = stream
            .info()
            .await
            .expect("official async-nats S102 info after rejected TTLs");
        json!({
            "messages": info.state.messages,
            "last_seq": info.state.last_sequence,
        })
    };
    let normal = js_expected_publish_outcome(
        &jetstream,
        "s102.a",
        async_nats::jetstream::message::PublishMessage::build()
            .payload(Bytes::from_static(b"normal")),
    )
    .await;
    let ttl_duration = js_expected_publish_outcome(
        &jetstream,
        "s102.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-TTL", "1s")
            .payload(Bytes::from_static(b"ttl-one")),
    )
    .await;
    let ttl_integer = js_expected_publish_outcome(
        &jetstream,
        "s102.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-TTL", "1")
            .payload(Bytes::from_static(b"ttl-one-int")),
    )
    .await;
    let ttl_fraction = js_expected_publish_outcome(
        &jetstream,
        "s102.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-TTL", "1.5s")
            .payload(Bytes::from_static(b"ttl-fraction")),
    )
    .await;
    let ttl_long = js_expected_publish_outcome(
        &jetstream,
        "s102.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-TTL", "3s")
            .payload(Bytes::from_static(b"ttl-long")),
    )
    .await;
    let state_immediate = {
        let info = stream
            .info()
            .await
            .expect("official async-nats S102 immediate stream info");
        json!({
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        })
    };
    let stored_ttl = {
        let message = stream
            .direct_get(2)
            .await
            .expect("official async-nats S102 direct get TTL message");
        json!({
            "seq": message.sequence,
            "payload": String::from_utf8_lossy(&message.payload),
            "ttl": message.headers.get("Nats-TTL").map(|value| value.as_str().to_owned()),
        })
    };
    let early_state = s102_wait_messages(&mut stream, 2, Duration::from_millis(2500)).await;
    let early_presence = json!({
        "seq2": stream.direct_get(2).await.is_ok(),
        "seq3": stream.direct_get(3).await.is_ok(),
        "seq4": stream.direct_get(4).await.is_ok(),
        "seq5": stream.direct_get(5).await.is_ok(),
    });
    let final_state = s102_wait_messages(&mut stream, 1, Duration::from_secs(5)).await;
    let final_presence = json!({
        "seq1": stream.direct_get(1).await.is_ok(),
        "seq5": stream.direct_get(5).await.is_ok(),
    });

    let mut never_stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S102N".to_owned(),
            subjects: vec!["s102n.>".to_owned()],
            allow_message_ttl: true,
            allow_direct: true,
            max_age: Duration::from_secs(1),
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S102 create max-age TTL stream");
    let never = js_expected_publish_outcome(
        &jetstream,
        "s102n.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-TTL", "never")
            .payload(Bytes::from_static(b"never")),
    )
    .await;
    let plain = js_expected_publish_outcome(
        &jetstream,
        "s102n.a",
        async_nats::jetstream::message::PublishMessage::build()
            .payload(Bytes::from_static(b"plain")),
    )
    .await;
    let ttl_five = js_expected_publish_outcome(
        &jetstream,
        "s102n.a",
        async_nats::jetstream::message::PublishMessage::build()
            .header("Nats-TTL", "5s")
            .payload(Bytes::from_static(b"ttl-five")),
    )
    .await;
    let never_immediate = {
        let info = never_stream
            .info()
            .await
            .expect("official async-nats S102 immediate max-age info");
        json!({
            "messages": info.state.messages,
            "first_seq": info.state.first_sequence,
            "last_seq": info.state.last_sequence,
        })
    };
    let never_final = s102_wait_messages(&mut never_stream, 1, Duration::from_secs(5)).await;
    let never_presence = json!({
        "seq1": never_stream.direct_get(1).await.is_ok(),
        "seq2": never_stream.direct_get(2).await.is_ok(),
        "seq3": never_stream.direct_get(3).await.is_ok(),
    });
    vec![json!({
        "event": "message_ttl",
        "disabled_normal": disabled_normal,
        "disabled_duration": disabled_duration,
        "disabled_never": disabled_never,
        "disabled_integer": disabled_integer,
        "disabled_short": disabled_short,
        "disabled_invalid": disabled_invalid,
        "disabled_zero": disabled_zero,
        "disabled_trailing_space": disabled_trailing_space,
        "disabled_zeroes": disabled_zeroes,
        "disabled_state": disabled_state,
        "short_ttl": short_ttl,
        "invalid_ttl": invalid_ttl,
        "zero_ttl": zero_ttl,
        "negative_integer_ttl": negative_integer_ttl,
        "negative_duration_ttl": negative_duration_ttl,
        "state_after_errors": state_after_errors,
        "normal": normal,
        "ttl_duration": ttl_duration,
        "ttl_integer": ttl_integer,
        "ttl_fraction": ttl_fraction,
        "ttl_long": ttl_long,
        "state_immediate": state_immediate,
        "stored_ttl": stored_ttl,
        "early_state": early_state,
        "early_presence": early_presence,
        "final_state": final_state,
        "final_presence": final_presence,
        "never": never,
        "plain": plain,
        "ttl_five": ttl_five,
        "never_immediate": never_immediate,
        "never_final": never_final,
        "never_presence": never_presence,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_message_counter_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-message-counter-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S101 counter server");
    let candidate_events = s101_message_counter_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    assert_eq!(event["disabled_normal"]["ok"], json!(true));
    assert_eq!(event["disabled_normal"]["seq"], json!(1));
    for (field, code, description) in [
        (
            "disabled_increment",
            "10168",
            "message counters is disabled",
        ),
        (
            "disabled_increment_payload",
            "10168",
            "message counters is disabled",
        ),
        ("missing", "10169", "message counter increment is missing"),
        (
            "missing_with_payload",
            "10169",
            "message counter increment is missing",
        ),
        (
            "invalid_increment",
            "10171",
            "message counter increment is invalid",
        ),
        ("increment_payload", "10170", "message counter has payload"),
        (
            "incompatible_expected_stream",
            "10171",
            "message counter increment is invalid",
        ),
        (
            "incompatible_expected_last_sequence",
            "10171",
            "message counter increment is invalid",
        ),
        (
            "incompatible_expected_last_msg_id",
            "10171",
            "message counter increment is invalid",
        ),
        (
            "incompatible_expected_subject_sequence",
            "10171",
            "message counter increment is invalid",
        ),
        (
            "incompatible_expected_subject_override",
            "10171",
            "message counter increment is invalid",
        ),
        (
            "incompatible_rollup",
            "10171",
            "message counter increment is invalid",
        ),
    ] {
        let error = event[field]["error"]
            .as_str()
            .unwrap_or_else(|| panic!("missing S101 error for {field}"));
        assert!(
            error.contains(code) && error.contains(description),
            "unexpected S101 {field} error: {error}"
        );
    }
    assert_eq!(
        event["disabled_state"],
        json!({"messages": 1, "last_seq": 1})
    );
    assert_eq!(
        event["state_after_errors"],
        json!({"messages": 0, "last_seq": 0})
    );
    assert_eq!(event["first"]["seq"], json!(1));
    assert_eq!(event["first"]["value"], json!("1"));
    assert_eq!(event["second"]["seq"], json!(2));
    assert_eq!(event["second"]["value"], json!("3"));
    assert_eq!(event["negative"]["seq"], json!(3));
    assert_eq!(event["negative"]["value"], json!("0"));
    assert_eq!(event["reset"]["value"], json!("1"));
    assert_eq!(event["zero"]["value"], json!("0"));
    assert_eq!(event["dedup_first"]["seq"], json!(6));
    assert_eq!(event["dedup_first"]["value"], json!("1"));
    assert_eq!(event["dedup_first"]["duplicate"], json!(false));
    assert_eq!(event["dedup_again"]["seq"], json!(6));
    assert_eq!(event["dedup_again"]["value"], Value::Null);
    assert_eq!(event["dedup_again"]["duplicate"], json!(true));
    assert_eq!(event["after_duplicate"]["seq"], json!(7));
    assert_eq!(event["after_duplicate"]["value"], json!("2"));
    assert_eq!(event["large_added"]["seq"], json!(8));
    assert_eq!(
        event["large_added"]["value"],
        json!("123456789012345678901234567892")
    );
    assert_eq!(event["large_incremented"]["seq"], json!(9));
    assert_eq!(
        event["large_incremented"]["value"],
        json!("123456789012345678901234567893")
    );
    assert_eq!(
        event["stored_first"],
        json!({
            "seq": 1,
            "subject": "s101.a",
            "payload": "{\"val\":\"1\"}",
            "incr": "1",
        })
    );
    assert_eq!(
        event["stored_latest"],
        json!({
            "seq": 9,
            "subject": "s101.a",
            "payload": "{\"val\":\"123456789012345678901234567893\"}",
            "incr": "1",
        })
    );
    assert_eq!(
        event["state_final"],
        json!({"messages": 9, "first_seq": 1, "last_seq": 9})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S101");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s101_message_counter_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate message counter differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S101 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s103_msg_delete_errors_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s103-delete")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S103 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S103".to_owned(),
            subjects: vec!["s103.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S103 create stream");
    let publish_one = js_publish_outcome(&jetstream, "s103.a", None, b"one").await;
    let publish_two = js_publish_outcome(&jetstream, "s103.a", None, b"two").await;
    let publish_three = js_publish_outcome(&jetstream, "s103.a", None, b"three").await;
    let typed_delete = s103_typed_delete_outcome(&mut stream, 2).await;
    let state_after_typed_delete = s103_stream_state(&mut stream).await;
    let typed_delete_missing = s103_typed_delete_outcome(&mut stream, 2).await;
    let state_after_missing = s103_stream_state(&mut stream).await;
    let empty_request = s103_delete_request_outcome(&client, b"").await;
    let empty_object = s103_delete_request_outcome(&client, b"{}").await;
    let whitespace_object = s103_delete_request_outcome(&client, b" { } ").await;
    let sequence_zero = s103_delete_request_outcome(&client, br#"{"seq":0}"#).await;
    let unknown_only = s103_delete_request_outcome(&client, br#"{"unknown":true}"#).await;
    let truncated_json = s103_delete_request_outcome(&client, b"{").await;
    let sequence_string = s103_delete_request_outcome(&client, br#"{"seq":"2"}"#).await;
    let sequence_negative = s103_delete_request_outcome(&client, br#"{"seq":-1}"#).await;
    let no_erase_string =
        s103_delete_request_outcome(&client, br#"{"seq":2,"no_erase":"no"}"#).await;
    let state_after_errors = s103_stream_state(&mut stream).await;
    let no_erase_delete =
        s103_delete_request_outcome(&client, br#"{"seq":1,"no_erase":true}"#).await;
    let state_after_no_erase = s103_stream_state(&mut stream).await;
    let unknown_extra_delete =
        s103_delete_request_outcome(&client, br#"{"seq":3,"extra":true}"#).await;
    let final_state = s103_stream_state(&mut stream).await;
    let typed_delete_after_empty = s103_typed_delete_outcome(&mut stream, 3).await;
    let final_state_after_missing = s103_stream_state(&mut stream).await;
    vec![json!({
        "event": "stream_msg_delete_errors",
        "publish_one": publish_one,
        "publish_two": publish_two,
        "publish_three": publish_three,
        "typed_delete": typed_delete,
        "state_after_typed_delete": state_after_typed_delete,
        "typed_delete_missing": typed_delete_missing,
        "state_after_missing": state_after_missing,
        "empty_request": empty_request,
        "empty_object": empty_object,
        "whitespace_object": whitespace_object,
        "sequence_zero": sequence_zero,
        "unknown_only": unknown_only,
        "truncated_json": truncated_json,
        "sequence_string": sequence_string,
        "sequence_negative": sequence_negative,
        "no_erase_string": no_erase_string,
        "state_after_errors": state_after_errors,
        "no_erase_delete": no_erase_delete,
        "state_after_no_erase": state_after_no_erase,
        "unknown_extra_delete": unknown_extra_delete,
        "final_state": final_state,
        "typed_delete_after_empty": typed_delete_after_empty,
        "final_state_after_missing": final_state_after_missing,
    })]
}

async fn s104_msg_get_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s104-msg-get")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S104 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S104".to_owned(),
            subjects: vec!["s104.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S104 create stream");
    let mut headers_one = async_nats::HeaderMap::new();
    headers_one.insert("X-Keep", "v");
    let mut headers_three = async_nats::HeaderMap::new();
    headers_three.insert("X-Keep", "v3");
    let publish_one = js_publish_outcome(&jetstream, "s104.a", Some(headers_one), b"one").await;
    let publish_two = js_publish_outcome(&jetstream, "s104.b", None, b"two").await;
    let publish_three =
        js_publish_outcome(&jetstream, "s104.a", Some(headers_three), b"three").await;
    let typed_seq_one = s104_message_outcome(stream.get_raw_message(1)).await;
    let typed_missing = s104_message_outcome(stream.get_raw_message(99)).await;
    let typed_first_from_one =
        s104_message_outcome(stream.get_first_raw_message_by_subject("s104.a", 1)).await;
    let typed_first_from_two =
        s104_message_outcome(stream.get_first_raw_message_by_subject("s104.a", 2)).await;
    let typed_next = s104_message_outcome(stream.get_next_raw_message_by_subject("s104.a")).await;
    let typed_last = s104_message_outcome(stream.get_last_raw_message_by_subject("s104.a")).await;
    let time_response = client
        .request(
            "$JS.API.STREAM.MSG.GET.S104".to_owned(),
            Bytes::from_static(br#"{"seq":1}"#),
        )
        .await
        .expect("S104 raw seq1 time response");
    let time_json: Value =
        serde_json::from_slice(&time_response.payload).expect("S104 raw seq1 time JSON");
    let time_one = time_json["message"]["time"]
        .as_str()
        .expect("S104 seq1 response time")
        .to_owned();
    let raw_seq_one = s104_get_request_outcome(&client, br#"{"seq":1}"#).await;
    let raw_no_hdr = s104_get_request_outcome(&client, br#"{"seq":1,"no_hdr":true}"#).await;
    let start_one_payload = format!(r#"{{"start_time":"{time_one}"}}"#);
    let raw_start_one = s104_get_request_outcome(&client, start_one_payload.as_bytes()).await;
    let raw_start_after =
        s104_get_request_outcome(&client, br#"{"start_time":"2099-01-01T00:00:00Z"}"#).await;
    let empty_request = s104_get_request_outcome(&client, b"").await;
    let empty_object = s104_get_request_outcome(&client, b"{}").await;
    let empty_whitespace = s104_get_request_outcome(&client, b" { } ").await;
    let unknown_field = s104_get_request_outcome(&client, br#"{"seq":1,"extra":true}"#).await;
    let batch_request = s104_get_request_outcome(&client, br#"{"seq":1,"batch":1}"#).await;
    let max_bytes_request = s104_get_request_outcome(&client, br#"{"seq":1,"max_bytes":1}"#).await;
    let seq_and_last =
        s104_get_request_outcome(&client, br#"{"seq":1,"last_by_subj":"s104.a"}"#).await;
    let seq_and_start_payload = format!(r#"{{"seq":1,"start_time":"{time_one}"}}"#);
    let seq_and_start = s104_get_request_outcome(&client, seq_and_start_payload.as_bytes()).await;
    let start_and_last_payload =
        format!(r#"{{"start_time":"{time_one}","last_by_subj":"s104.a"}}"#);
    let start_and_last = s104_get_request_outcome(&client, start_and_last_payload.as_bytes()).await;
    let last_and_next = s104_get_request_outcome(
        &client,
        br#"{"last_by_subj":"s104.a","next_by_subj":"s104.a"}"#,
    )
    .await;
    let empty_last = s104_get_request_outcome(&client, br#"{"last_by_subj":""}"#).await;
    let seq_string = s104_get_request_outcome(&client, br#"{"seq":"1"}"#).await;
    let no_hdr_string = s104_get_request_outcome(&client, br#"{"seq":1,"no_hdr":"yes"}"#).await;
    let start_number = s104_get_request_outcome(&client, br#"{"start_time":1}"#).await;
    let truncated_json = s104_get_request_outcome(&client, b"{").await;
    vec![json!({
        "event": "stream_msg_get_validation",
        "publish_one": publish_one,
        "publish_two": publish_two,
        "publish_three": publish_three,
        "typed_seq_one": typed_seq_one,
        "typed_missing": typed_missing,
        "typed_first_from_one": typed_first_from_one,
        "typed_first_from_two": typed_first_from_two,
        "typed_next": typed_next,
        "typed_last": typed_last,
        "raw_seq_one": raw_seq_one,
        "raw_no_hdr": raw_no_hdr,
        "raw_start_one": raw_start_one,
        "raw_start_after": raw_start_after,
        "empty_request": empty_request,
        "empty_object": empty_object,
        "empty_whitespace": empty_whitespace,
        "unknown_field": unknown_field,
        "batch_request": batch_request,
        "max_bytes_request": max_bytes_request,
        "seq_and_last": seq_and_last,
        "seq_and_start": seq_and_start,
        "start_and_last": start_and_last,
        "last_and_next": last_and_next,
        "empty_last": empty_last,
        "seq_string": seq_string,
        "no_hdr_string": no_hdr_string,
        "start_number": start_number,
        "truncated_json": truncated_json,
    })]
}

async fn s105_purge_validation_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s105-purge")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S105 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S105".to_owned(),
            subjects: vec!["s105.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S105 create stream");
    for index in 0..5 {
        let _ =
            js_publish_outcome(&jetstream, "s105.a", None, format!("m{index}").as_bytes()).await;
    }
    let state_initial = s103_stream_state(&mut stream).await;
    let seq_and_keep = s105_purge_request_outcome(&client, br#"{"seq":3,"keep":2}"#).await;
    let unknown_field = s105_purge_request_outcome(&client, br#"{"seq":2,"extra":true}"#).await;
    let seq_string = s105_purge_request_outcome(&client, br#"{"seq":"2"}"#).await;
    let keep_string = s105_purge_request_outcome(&client, br#"{"keep":"2"}"#).await;
    let filter_number = s105_purge_request_outcome(&client, br#"{"filter":2}"#).await;
    let array_request = s105_purge_request_outcome(&client, br#"[1,2]"#).await;
    let truncated_json = s105_purge_request_outcome(&client, b"{").await;
    let state_after_invalid = s103_stream_state(&mut stream).await;
    let zero_seq = s105_purge_request_outcome(&client, br#"{"seq":0}"#).await;
    let state_after_zero_seq = s103_stream_state(&mut stream).await;
    for index in 0..2 {
        let _ =
            js_publish_outcome(&jetstream, "s105.a", None, format!("n{index}").as_bytes()).await;
    }
    let zero_keep = s105_purge_request_outcome(&client, br#"{"keep":0}"#).await;
    let state_after_zero_keep = s103_stream_state(&mut stream).await;
    for index in 0..5 {
        let _ =
            js_publish_outcome(&jetstream, "s105.a", None, format!("e{index}").as_bytes()).await;
    }
    let empty_filter = s105_purge_request_outcome(&client, br#"{"filter":""}"#).await;
    let state_after_empty_filter = s103_stream_state(&mut stream).await;
    for index in 0..5 {
        let _ =
            js_publish_outcome(&jetstream, "s105.a", None, format!("j{index}").as_bytes()).await;
    }
    let non_json = s105_purge_request_outcome(&client, b"not-json").await;
    let state_after_non_json = s103_stream_state(&mut stream).await;
    for index in 0..5 {
        let _ =
            js_publish_outcome(&jetstream, "s105.a", None, format!("t{index}").as_bytes()).await;
    }
    let typed_purge = match stream.purge().sequence(20).await {
        Ok(response) => json!({
            "ok": true,
            "success": response.success,
            "purged": response.purged,
        }),
        Err(error) => json!({"ok": false, "error": error.to_string()}),
    };
    let state_after_typed = s103_stream_state(&mut stream).await;
    vec![json!({
        "event": "stream_purge_validation",
        "state_initial": state_initial,
        "seq_and_keep": seq_and_keep,
        "unknown_field": unknown_field,
        "seq_string": seq_string,
        "keep_string": keep_string,
        "filter_number": filter_number,
        "array_request": array_request,
        "truncated_json": truncated_json,
        "state_after_invalid": state_after_invalid,
        "zero_seq": zero_seq,
        "state_after_zero_seq": state_after_zero_seq,
        "zero_keep": zero_keep,
        "state_after_zero_keep": state_after_zero_keep,
        "empty_filter": empty_filter,
        "state_after_empty_filter": state_after_empty_filter,
        "non_json": non_json,
        "state_after_non_json": state_after_non_json,
        "typed_purge": typed_purge,
        "state_after_typed": state_after_typed,
    })]
}

async fn s106_stream_page_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s106-page")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S106 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    for (name, subject) in [
        ("S106A", "s106.a.>"),
        ("S106B", "s106.b.>"),
        ("S106C", "other.>"),
    ] {
        jetstream
            .create_stream(async_nats::jetstream::stream::Config {
                name: name.to_owned(),
                subjects: vec![subject.to_owned()],
                storage: async_nats::jetstream::stream::StorageType::Memory,
                ..Default::default()
            })
            .await
            .expect("official async-nats S106 create stream");
    }
    let typed_names = match jetstream.stream_names().try_collect::<Vec<String>>().await {
        Ok(mut names) => {
            names.sort();
            json!({"ok": true, "names": names})
        }
        Err(error) => json!({"ok": false, "error": error.to_string()}),
    };
    let names_filter_a =
        s106_page_request_outcome(&client, "STREAM.NAMES", br#"{"subject":"s106.a.x"}"#).await;
    let names_filter_star =
        s106_page_request_outcome(&client, "STREAM.NAMES", br#"{"subject":"s106.>"}"#).await;
    let names_offset_one =
        s106_page_request_outcome(&client, "STREAM.NAMES", br#"{"offset":1}"#).await;
    let names_offset_large =
        s106_page_request_outcome(&client, "STREAM.NAMES", br#"{"offset":10}"#).await;
    let names_negative_offset =
        s106_page_request_outcome(&client, "STREAM.NAMES", br#"{"offset":-1}"#).await;
    let names_non_json = s106_page_request_outcome(&client, "STREAM.NAMES", b"not-json").await;
    let list_filter_a = s106_list_summary(
        s106_page_request_outcome(&client, "STREAM.LIST", br#"{"subject":"s106.a.x"}"#).await,
    );
    let list_filter_star = s106_list_summary(
        s106_page_request_outcome(&client, "STREAM.LIST", br#"{"subject":"s106.>"}"#).await,
    );
    let list_offset_large = s106_list_summary(
        s106_page_request_outcome(&client, "STREAM.LIST", br#"{"offset":10}"#).await,
    );
    let list_non_json =
        s106_list_summary(s106_page_request_outcome(&client, "STREAM.LIST", b"not-json").await);
    let names_unknown =
        s106_page_request_outcome(&client, "STREAM.NAMES", br#"{"offset":0,"extra":1}"#).await;
    let names_offset_string =
        s106_page_request_outcome(&client, "STREAM.NAMES", br#"{"offset":"1"}"#).await;
    let names_array = s106_page_request_outcome(&client, "STREAM.NAMES", br#"[1]"#).await;
    let list_subject_number =
        s106_page_request_outcome(&client, "STREAM.LIST", br#"{"subject":1}"#).await;
    let list_offset_float =
        s106_page_request_outcome(&client, "STREAM.LIST", br#"{"offset":1.5}"#).await;
    let list_truncated = s106_page_request_outcome(&client, "STREAM.LIST", b"{").await;
    vec![json!({
        "event": "stream_page_validation",
        "typed_names": typed_names,
        "names_filter_a": names_filter_a,
        "names_filter_star": names_filter_star,
        "names_offset_one": names_offset_one,
        "names_offset_large": names_offset_large,
        "names_negative_offset": names_negative_offset,
        "names_non_json": names_non_json,
        "list_filter_a": list_filter_a,
        "list_filter_star": list_filter_star,
        "list_offset_large": list_offset_large,
        "list_non_json": list_non_json,
        "names_unknown": names_unknown,
        "names_offset_string": names_offset_string,
        "names_array": names_array,
        "list_subject_number": list_subject_number,
        "list_offset_float": list_offset_float,
        "list_truncated": list_truncated,
    })]
}

async fn s107_consumer_page_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s107-consumer-page")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S107 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S107".to_owned(),
            subjects: vec!["s107.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S107 create stream");
    for name in ["C1", "C2", "C3"] {
        stream
            .create_consumer(async_nats::jetstream::consumer::pull::Config {
                durable_name: Some(name.to_owned()),
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                ..Default::default()
            })
            .await
            .expect("official async-nats S107 create consumer");
    }
    let typed_names = match stream.consumer_names().try_collect::<Vec<String>>().await {
        Ok(mut names) => {
            names.sort();
            json!({"ok": true, "names": names})
        }
        Err(error) => json!({"ok": false, "error": error.to_string()}),
    };
    let names_offset_one =
        s107_consumer_request_outcome(&client, "CONSUMER.NAMES.S107", br#"{"offset":1}"#).await;
    let names_offset_large =
        s107_consumer_request_outcome(&client, "CONSUMER.NAMES.S107", br#"{"offset":10}"#).await;
    let names_negative_offset =
        s107_consumer_request_outcome(&client, "CONSUMER.NAMES.S107", br#"{"offset":-1}"#).await;
    let names_non_json =
        s107_consumer_request_outcome(&client, "CONSUMER.NAMES.S107", b"not-json").await;
    let list_offset_one = s107_consumer_list_summary(
        s107_consumer_request_outcome(&client, "CONSUMER.LIST.S107", br#"{"offset":1}"#).await,
    );
    let list_offset_large = s107_consumer_list_summary(
        s107_consumer_request_outcome(&client, "CONSUMER.LIST.S107", br#"{"offset":10}"#).await,
    );
    let list_non_json = s107_consumer_list_summary(
        s107_consumer_request_outcome(&client, "CONSUMER.LIST.S107", b"not-json").await,
    );
    let names_unknown =
        s107_consumer_request_outcome(&client, "CONSUMER.NAMES.S107", br#"{"offset":0,"extra":1}"#)
            .await;
    let names_offset_string =
        s107_consumer_request_outcome(&client, "CONSUMER.NAMES.S107", br#"{"offset":"1"}"#).await;
    let names_array =
        s107_consumer_request_outcome(&client, "CONSUMER.NAMES.S107", br#"[1]"#).await;
    let names_truncated = s107_consumer_request_outcome(&client, "CONSUMER.NAMES.S107", b"{").await;
    let list_offset_float =
        s107_consumer_request_outcome(&client, "CONSUMER.LIST.S107", br#"{"offset":1.5}"#).await;
    let list_array = s107_consumer_request_outcome(&client, "CONSUMER.LIST.S107", br#"[1]"#).await;
    let missing_bad_json =
        s107_consumer_request_outcome(&client, "CONSUMER.NAMES.MISSING", b"{").await;
    let missing_valid =
        s107_consumer_request_outcome(&client, "CONSUMER.NAMES.MISSING", b"{}").await;
    vec![json!({
        "event": "consumer_page_validation",
        "typed_names": typed_names,
        "names_offset_one": names_offset_one,
        "names_offset_large": names_offset_large,
        "names_negative_offset": names_negative_offset,
        "names_non_json": names_non_json,
        "list_offset_one": list_offset_one,
        "list_offset_large": list_offset_large,
        "list_non_json": list_non_json,
        "names_unknown": names_unknown,
        "names_offset_string": names_offset_string,
        "names_array": names_array,
        "names_truncated": names_truncated,
        "list_offset_float": list_offset_float,
        "list_array": list_array,
        "missing_bad_json": missing_bad_json,
        "missing_valid": missing_valid,
    })]
}

async fn s108_empty_request_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s108-empty-request")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S108 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S108".to_owned(),
            subjects: vec!["s108.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S108 create stream");
    for name in ["C1", "C2", "C3"] {
        stream
            .create_consumer(async_nats::jetstream::consumer::pull::Config {
                durable_name: Some(name.to_owned()),
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                ..Default::default()
            })
            .await
            .expect("official async-nats S108 create consumer");
    }
    for name in ["S108B", "S108C"] {
        jetstream
            .create_stream(async_nats::jetstream::stream::Config {
                name: name.to_owned(),
                subjects: vec![format!("{}.>", name.to_ascii_lowercase())],
                storage: async_nats::jetstream::stream::StorageType::Memory,
                ..Default::default()
            })
            .await
            .expect("official async-nats S108 create auxiliary stream");
    }
    let info_invalid_json =
        s107_consumer_request_outcome(&client, "CONSUMER.INFO.S108.C1", b"x").await;
    let info_object =
        s107_consumer_request_outcome(&client, "CONSUMER.INFO.S108.C1", br#"{"x":1}"#).await;
    let info_array =
        s107_consumer_request_outcome(&client, "CONSUMER.INFO.S108.C1", br#"[1]"#).await;
    let info_null = s107_consumer_request_outcome(&client, "CONSUMER.INFO.S108.C1", b"null").await;
    let info_space = s107_consumer_request_outcome(&client, "CONSUMER.INFO.S108.C1", b" ").await;
    let info_empty = s108_consumer_info_summary(
        s107_consumer_request_outcome(&client, "CONSUMER.INFO.S108.C1", b"").await,
    );
    let info_empty_object = s108_consumer_info_summary(
        s107_consumer_request_outcome(&client, "CONSUMER.INFO.S108.C1", br#"{}"#).await,
    );
    let info_whitespace_object = s108_consumer_info_summary(
        s107_consumer_request_outcome(&client, "CONSUMER.INFO.S108.C1", b" { } ").await,
    );
    let delete_invalid_json =
        s107_consumer_request_outcome(&client, "CONSUMER.DELETE.S108.C1", b"x").await;
    let delete_object =
        s107_consumer_request_outcome(&client, "CONSUMER.DELETE.S108.C1", br#"{"x":1}"#).await;
    let delete_array =
        s107_consumer_request_outcome(&client, "CONSUMER.DELETE.S108.C1", br#"[1]"#).await;
    let delete_null =
        s107_consumer_request_outcome(&client, "CONSUMER.DELETE.S108.C1", b"null").await;
    let delete_space =
        s107_consumer_request_outcome(&client, "CONSUMER.DELETE.S108.C1", b" ").await;
    let info_still_present = s108_consumer_info_summary(
        s107_consumer_request_outcome(&client, "CONSUMER.INFO.S108.C1", b"").await,
    );
    let delete_empty = s107_consumer_request_outcome(&client, "CONSUMER.DELETE.S108.C1", b"").await;
    let delete_empty_object =
        s107_consumer_request_outcome(&client, "CONSUMER.DELETE.S108.C2", br#"{}"#).await;
    let delete_whitespace_object =
        s107_consumer_request_outcome(&client, "CONSUMER.DELETE.S108.C3", b" { } ").await;
    let names_after_delete =
        s107_consumer_request_outcome(&client, "CONSUMER.NAMES.S108", br#"{}"#).await;
    let stream_delete_invalid_json =
        s107_consumer_request_outcome(&client, "STREAM.DELETE.S108", b"x").await;
    let stream_delete_object =
        s107_consumer_request_outcome(&client, "STREAM.DELETE.S108", br#"{"x":1}"#).await;
    let stream_delete_array =
        s107_consumer_request_outcome(&client, "STREAM.DELETE.S108", br#"[1]"#).await;
    let stream_delete_null =
        s107_consumer_request_outcome(&client, "STREAM.DELETE.S108", b"null").await;
    let stream_delete_empty =
        s107_consumer_request_outcome(&client, "STREAM.DELETE.S108B", b"").await;
    let stream_delete_empty_object =
        s107_consumer_request_outcome(&client, "STREAM.DELETE.S108C", br#"{}"#).await;
    let stream_delete_whitespace_object =
        s107_consumer_request_outcome(&client, "STREAM.DELETE.S108", b" { } ").await;
    vec![json!({
        "event": "empty_request_validation",
        "info_invalid_json": info_invalid_json,
        "info_object": info_object,
        "info_array": info_array,
        "info_null": info_null,
        "info_space": info_space,
        "info_empty": info_empty,
        "info_empty_object": info_empty_object,
        "info_whitespace_object": info_whitespace_object,
        "delete_invalid_json": delete_invalid_json,
        "delete_object": delete_object,
        "delete_array": delete_array,
        "delete_null": delete_null,
        "delete_space": delete_space,
        "info_still_present": info_still_present,
        "delete_empty": delete_empty,
        "delete_empty_object": delete_empty_object,
        "delete_whitespace_object": delete_whitespace_object,
        "names_after_delete": names_after_delete,
        "stream_delete_invalid_json": stream_delete_invalid_json,
        "stream_delete_object": stream_delete_object,
        "stream_delete_array": stream_delete_array,
        "stream_delete_null": stream_delete_null,
        "stream_delete_empty": stream_delete_empty,
        "stream_delete_empty_object": stream_delete_empty_object,
        "stream_delete_whitespace_object": stream_delete_whitespace_object,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_message_ttl_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-message-ttl-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S102 TTL server");
    let candidate_events = s102_message_ttl_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    assert_eq!(event["disabled_normal"]["seq"], json!(1));
    for (field, code, description) in [
        ("disabled_duration", "10166", "per-message TTL is disabled"),
        ("disabled_never", "10166", "per-message TTL is disabled"),
        ("disabled_integer", "10166", "per-message TTL is disabled"),
        ("disabled_short", "10165", "invalid per-message TTL"),
        ("disabled_invalid", "10165", "invalid per-message TTL"),
        ("disabled_zero", "10165", "invalid per-message TTL"),
        (
            "disabled_trailing_space",
            "10165",
            "invalid per-message TTL",
        ),
        ("short_ttl", "10165", "invalid per-message TTL"),
        ("invalid_ttl", "10165", "invalid per-message TTL"),
        ("zero_ttl", "10165", "invalid per-message TTL"),
        ("negative_integer_ttl", "10165", "invalid per-message TTL"),
        ("negative_duration_ttl", "10165", "invalid per-message TTL"),
    ] {
        let error = event[field]["error"]
            .as_str()
            .unwrap_or_else(|| panic!("missing S102 error for {field}"));
        assert!(
            error.contains(code) && error.contains(description),
            "unexpected S102 {field} error: {error}"
        );
    }
    assert_eq!(event["disabled_zeroes"]["ok"], json!(true));
    assert_eq!(event["disabled_zeroes"]["seq"], json!(2));
    assert_eq!(
        event["disabled_state"],
        json!({"messages": 2, "first_seq": 1, "last_seq": 2})
    );
    assert_eq!(
        event["state_after_errors"],
        json!({"messages": 0, "last_seq": 0})
    );
    assert_eq!(event["normal"]["seq"], json!(1));
    assert_eq!(event["ttl_duration"]["seq"], json!(2));
    assert_eq!(event["ttl_integer"]["seq"], json!(3));
    assert_eq!(event["ttl_fraction"]["seq"], json!(4));
    assert_eq!(event["ttl_long"]["seq"], json!(5));
    assert_eq!(
        event["state_immediate"],
        json!({"messages": 5, "first_seq": 1, "last_seq": 5})
    );
    assert_eq!(
        event["stored_ttl"],
        json!({"seq": 2, "payload": "ttl-one", "ttl": "1s"})
    );
    assert_eq!(
        event["early_state"],
        json!({"messages": 2, "first_seq": 1, "last_seq": 5})
    );
    assert_eq!(
        event["early_presence"],
        json!({"seq2": false, "seq3": false, "seq4": false, "seq5": true})
    );
    assert_eq!(
        event["final_state"],
        json!({"messages": 1, "first_seq": 1, "last_seq": 5})
    );
    assert_eq!(
        event["final_presence"],
        json!({"seq1": true, "seq5": false})
    );
    assert_eq!(event["never"]["seq"], json!(1));
    assert_eq!(event["plain"]["seq"], json!(2));
    assert_eq!(event["ttl_five"]["seq"], json!(3));
    assert_eq!(
        event["never_immediate"],
        json!({"messages": 3, "first_seq": 1, "last_seq": 3})
    );
    assert_eq!(
        event["never_final"],
        json!({"messages": 1, "first_seq": 1, "last_seq": 3})
    );
    assert_eq!(
        event["never_presence"],
        json!({"seq1": true, "seq2": false, "seq3": false})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S102");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s102_message_ttl_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate message TTL differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S102 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_msg_delete_errors_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-msg-delete-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S103 delete server");
    let candidate_events = s103_msg_delete_errors_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    assert_eq!(event["publish_one"]["seq"], json!(1));
    assert_eq!(event["publish_two"]["seq"], json!(2));
    assert_eq!(event["publish_three"]["seq"], json!(3));
    assert_eq!(event["typed_delete"]["ok"], json!(true));
    assert_eq!(event["typed_delete"]["deleted"], json!(true));
    assert_eq!(
        event["state_after_typed_delete"],
        json!({"messages": 2, "first_seq": 1, "last_seq": 3})
    );
    let missing_error = event["typed_delete_missing"]["error"]
        .as_str()
        .unwrap_or_else(|| panic!("missing S103 typed delete error"));
    assert!(
        missing_error.contains("10043") && missing_error.contains("sequence 2 not found"),
        "unexpected S103 typed delete error: {missing_error}"
    );
    assert_eq!(event["typed_delete_after_empty"]["ok"], json!(true));
    assert_eq!(event["typed_delete_after_empty"]["deleted"], json!(true));
    for field in ["empty_request", "empty_object", "whitespace_object"] {
        assert_eq!(event[field]["error"]["code"], json!(400));
        assert_eq!(event[field]["error"]["err_code"], json!(10003));
        assert_eq!(event[field]["error"]["description"], json!("bad request"));
    }
    for (field, description) in [
        ("sequence_zero", "sequence 0 not found"),
        (
            "unknown_only",
            "invalid JSON: json: unknown field \"unknown\"",
        ),
        (
            "sequence_string",
            "invalid JSON: json: cannot unmarshal string into Go struct field JSApiMsgDeleteRequest.seq of type uint64",
        ),
        (
            "sequence_negative",
            "invalid JSON: json: cannot unmarshal number -1 into Go struct field JSApiMsgDeleteRequest.seq of type uint64",
        ),
        (
            "no_erase_string",
            "invalid JSON: json: cannot unmarshal string into Go struct field JSApiMsgDeleteRequest.no_erase of type bool",
        ),
    ] {
        assert_eq!(
            event[field]["error"]["description"],
            json!(description),
            "unexpected S103 {field} description"
        );
    }
    assert_eq!(event["sequence_zero"]["error"]["code"], json!(400));
    assert_eq!(event["sequence_zero"]["error"]["err_code"], json!(10043));
    assert_eq!(event["truncated_json"]["error"]["err_code"], json!(10025));
    assert_eq!(
        event["truncated_json"]["error"]["description"],
        json!("invalid JSON: unexpected EOF")
    );
    assert_eq!(
        event["state_after_errors"],
        json!({"messages": 2, "first_seq": 1, "last_seq": 3})
    );
    assert_eq!(event["no_erase_delete"]["success"], json!(true));
    assert_eq!(
        event["state_after_no_erase"],
        json!({"messages": 1, "first_seq": 3, "last_seq": 3})
    );
    assert_eq!(
        event["unknown_extra_delete"]["error"]["description"],
        json!("invalid JSON: json: unknown field \"extra\"")
    );
    assert_eq!(
        event["unknown_extra_delete"]["error"]["err_code"],
        json!(10025)
    );
    assert_eq!(
        event["final_state"],
        json!({"messages": 1, "first_seq": 3, "last_seq": 3})
    );
    assert_eq!(
        event["final_state_after_missing"],
        json!({"messages": 0, "first_seq": 4, "last_seq": 3})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S103");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s103_msg_delete_errors_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate STREAM.MSG.DELETE errors differ from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S103 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_msg_get_validation_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-msg-get-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S104 MSG.GET server");
    let candidate_events = s104_msg_get_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    assert_eq!(event["publish_one"]["seq"], json!(1));
    assert_eq!(event["publish_two"]["seq"], json!(2));
    assert_eq!(event["publish_three"]["seq"], json!(3));
    assert_eq!(
        event["typed_seq_one"],
        json!({"ok": true, "seq": 1, "subject": "s104.a", "payload": "one", "keep": "v"})
    );
    let missing_error = event["typed_missing"]["error"]
        .as_str()
        .unwrap_or_else(|| panic!("missing S104 typed get error"));
    assert!(
        missing_error.contains("no message found"),
        "unexpected S104 typed get error: {missing_error}"
    );
    assert_eq!(event["typed_first_from_one"]["seq"], json!(1));
    assert_eq!(event["typed_first_from_two"]["seq"], json!(3));
    assert_eq!(event["typed_next"]["seq"], json!(1));
    assert_eq!(event["typed_last"]["seq"], json!(3));
    assert_eq!(event["raw_seq_one"]["message"]["seq"], json!(1));
    assert!(
        event["raw_seq_one"]["message"]["hdrs"].as_str().is_some(),
        "S104 raw seq1 should include hdrs"
    );
    assert_eq!(event["raw_no_hdr"]["message"]["seq"], json!(1));
    assert!(
        event["raw_no_hdr"]["message"].get("hdrs").is_none(),
        "S104 no_hdr must omit hdrs"
    );
    assert_eq!(event["raw_start_one"]["message"]["seq"], json!(1));
    assert_eq!(event["raw_start_after"]["error"]["code"], json!(404));
    assert_eq!(event["raw_start_after"]["error"]["err_code"], json!(10037));
    for field in [
        "empty_request",
        "empty_object",
        "empty_whitespace",
        "batch_request",
        "max_bytes_request",
        "seq_and_last",
        "seq_and_start",
        "start_and_last",
        "last_and_next",
        "empty_last",
    ] {
        assert_eq!(event[field]["error"]["code"], json!(400), "S104 {field}");
        assert_eq!(
            event[field]["error"]["err_code"],
            json!(10003),
            "S104 {field}"
        );
        assert_eq!(
            event[field]["error"]["description"],
            json!("bad request"),
            "S104 {field}"
        );
    }
    assert_eq!(
        event["unknown_field"]["error"]["description"],
        json!("invalid JSON: json: unknown field \"extra\"")
    );
    for (field, description) in [
        (
            "seq_string",
            "invalid JSON: json: cannot unmarshal string into Go struct field JSApiMsgGetRequest.seq of type uint64",
        ),
        (
            "no_hdr_string",
            "invalid JSON: json: cannot unmarshal string into Go struct field JSApiMsgGetRequest.no_hdr of type bool",
        ),
        (
            "start_number",
            "invalid JSON: json: cannot unmarshal number into Go struct field JSApiMsgGetRequest.start_time of type time.Time",
        ),
    ] {
        assert_eq!(
            event[field]["error"]["description"],
            json!(description),
            "S104 {field}"
        );
    }
    assert_eq!(
        event["truncated_json"]["error"]["description"],
        json!("invalid JSON: unexpected EOF")
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S104");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events = s104_msg_get_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate STREAM.MSG.GET validation differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S104 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jetstream_purge_validation_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-purge-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S105 purge server");
    let candidate_events = s105_purge_validation_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    assert_eq!(
        event["state_initial"],
        json!({"messages": 5, "first_seq": 1, "last_seq": 5})
    );
    assert_eq!(event["seq_and_keep"]["error"]["code"], json!(400));
    assert_eq!(event["seq_and_keep"]["error"]["err_code"], json!(10003));
    assert_eq!(
        event["seq_and_keep"]["error"]["description"],
        json!("bad request")
    );
    assert_eq!(
        event["unknown_field"]["error"]["description"],
        json!("invalid JSON: json: unknown field \"extra\"")
    );
    for (field, description) in [
        (
            "seq_string",
            "invalid JSON: json: cannot unmarshal string into Go struct field JSApiStreamPurgeRequest.seq of type uint64",
        ),
        (
            "keep_string",
            "invalid JSON: json: cannot unmarshal string into Go struct field JSApiStreamPurgeRequest.keep of type uint64",
        ),
        (
            "filter_number",
            "invalid JSON: json: cannot unmarshal number into Go struct field JSApiStreamPurgeRequest.filter of type string",
        ),
        (
            "array_request",
            "invalid JSON: json: cannot unmarshal array into Go value of type server.JSApiStreamPurgeRequest",
        ),
        ("truncated_json", "invalid JSON: unexpected EOF"),
    ] {
        assert_eq!(
            event[field]["error"]["description"],
            json!(description),
            "S105 {field}"
        );
    }
    assert_eq!(
        event["state_after_invalid"],
        json!({"messages": 5, "first_seq": 1, "last_seq": 5})
    );
    for (field, state_field, purged, state) in [
        (
            "zero_seq",
            "state_after_zero_seq",
            5,
            json!({"messages": 0, "first_seq": 6, "last_seq": 5}),
        ),
        (
            "zero_keep",
            "state_after_zero_keep",
            2,
            json!({"messages": 0, "first_seq": 8, "last_seq": 7}),
        ),
        (
            "empty_filter",
            "state_after_empty_filter",
            5,
            json!({"messages": 0, "first_seq": 13, "last_seq": 12}),
        ),
        (
            "non_json",
            "state_after_non_json",
            5,
            json!({"messages": 0, "first_seq": 18, "last_seq": 17}),
        ),
    ] {
        assert_eq!(event[field]["success"], json!(true), "S105 {field}");
        assert_eq!(event[field]["purged"], json!(purged), "S105 {field}");
        assert_eq!(event[state_field], state, "S105 {field}");
    }
    assert_eq!(event["typed_purge"]["ok"], json!(true));
    assert_eq!(event["typed_purge"]["success"], json!(true));
    assert_eq!(event["typed_purge"]["purged"], json!(2));
    assert_eq!(
        event["state_after_typed"],
        json!({"messages": 3, "first_seq": 20, "last_seq": 22})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S105");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s105_purge_validation_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate STREAM.PURGE validation differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S105 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_names_list_validation_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-stream-page-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S106 stream page server");
    let candidate_events = s106_stream_page_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    assert_eq!(
        event["typed_names"],
        json!({"ok": true, "names": ["S106A", "S106B", "S106C"]})
    );
    assert_eq!(event["names_filter_a"]["total"], json!(1));
    assert_eq!(event["names_filter_a"]["streams"], json!(["S106A"]));
    assert_eq!(event["names_filter_star"]["total"], json!(2));
    assert_eq!(
        event["names_filter_star"]["streams"],
        json!(["S106A", "S106B"])
    );
    assert_eq!(event["names_offset_one"]["total"], json!(3));
    assert_eq!(event["names_offset_one"]["offset"], json!(1));
    assert_eq!(
        event["names_offset_one"]["streams"],
        json!(["S106B", "S106C"])
    );
    assert_eq!(event["names_offset_large"]["total"], json!(3));
    assert_eq!(event["names_offset_large"]["offset"], json!(3));
    assert_eq!(event["names_offset_large"]["streams"], Value::Null);
    assert_eq!(event["names_negative_offset"]["offset"], json!(0));
    assert_eq!(
        event["names_negative_offset"]["streams"],
        json!(["S106A", "S106B", "S106C"])
    );
    assert_eq!(
        event["names_non_json"]["streams"],
        json!(["S106A", "S106B", "S106C"])
    );
    assert_eq!(event["list_filter_a"]["total"], json!(1));
    assert_eq!(event["list_filter_a"]["names"], json!(["S106A"]));
    assert_eq!(event["list_filter_star"]["total"], json!(2));
    assert_eq!(
        event["list_filter_star"]["names"],
        json!(["S106A", "S106B"])
    );
    assert_eq!(event["list_offset_large"]["total"], json!(3));
    assert_eq!(event["list_offset_large"]["offset"], json!(3));
    assert_eq!(event["list_offset_large"]["names"], json!([]));
    assert_eq!(
        event["list_non_json"]["names"],
        json!(["S106A", "S106B", "S106C"])
    );
    assert_eq!(
        event["names_unknown"]["error"]["description"],
        json!("invalid JSON: json: unknown field \"extra\"")
    );
    assert_eq!(event["names_unknown"]["streams"], Value::Null);
    for (field, description) in [
        (
            "names_offset_string",
            "invalid JSON: json: cannot unmarshal string into Go struct field JSApiStreamNamesRequest.offset of type int",
        ),
        (
            "names_array",
            "invalid JSON: json: cannot unmarshal array into Go value of type server.JSApiStreamNamesRequest",
        ),
        (
            "list_subject_number",
            "invalid JSON: json: cannot unmarshal number into Go struct field JSApiStreamListRequest.subject of type string",
        ),
        (
            "list_offset_float",
            "invalid JSON: json: cannot unmarshal number 1.5 into Go struct field JSApiStreamListRequest.offset of type int",
        ),
        ("list_truncated", "invalid JSON: unexpected EOF"),
    ] {
        assert_eq!(
            event[field]["error"]["description"],
            json!(description),
            "S106 {field}"
        );
    }
    assert_eq!(event["names_array"]["streams"], Value::Null);
    assert_eq!(event["list_truncated"]["streams"], json!([]));

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S106");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s106_stream_page_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate STREAM.NAMES/LIST validation differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S106 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_names_list_validation_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-consumer-page-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S107 consumer page server");
    let candidate_events = s107_consumer_page_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    assert_eq!(
        event["typed_names"],
        json!({"ok": true, "names": ["C1", "C2", "C3"]})
    );
    assert_eq!(event["names_offset_one"]["total"], json!(3));
    assert_eq!(event["names_offset_one"]["offset"], json!(1));
    assert_eq!(event["names_offset_one"]["limit"], json!(1024));
    assert_eq!(event["names_offset_one"]["consumers"], json!(["C2", "C3"]));
    assert_eq!(event["names_offset_large"]["offset"], json!(3));
    assert_eq!(event["names_offset_large"]["consumers"], json!([]));
    assert_eq!(event["names_negative_offset"]["offset"], json!(0));
    assert_eq!(
        event["names_negative_offset"]["consumers"],
        json!(["C1", "C2", "C3"])
    );
    assert_eq!(
        event["names_non_json"]["consumers"],
        json!(["C1", "C2", "C3"])
    );
    assert_eq!(event["list_offset_one"]["total"], json!(3));
    assert_eq!(event["list_offset_one"]["offset"], json!(1));
    assert_eq!(event["list_offset_one"]["limit"], json!(256));
    assert_eq!(event["list_offset_one"]["names"], json!(["C2", "C3"]));
    assert_eq!(event["list_offset_large"]["offset"], json!(3));
    assert_eq!(event["list_offset_large"]["names"], json!([]));
    assert_eq!(event["list_non_json"]["names"], json!(["C1", "C2", "C3"]));
    assert_eq!(
        event["names_unknown"]["error"]["description"],
        json!("invalid JSON: json: unknown field \"extra\"")
    );
    assert_eq!(event["names_unknown"]["consumers"], json!([]));
    for (field, description) in [
        (
            "names_offset_string",
            "invalid JSON: json: cannot unmarshal string into Go struct field JSApiConsumersRequest.offset of type int",
        ),
        (
            "names_array",
            "invalid JSON: json: cannot unmarshal array into Go value of type server.JSApiConsumersRequest",
        ),
        ("names_truncated", "invalid JSON: unexpected EOF"),
        (
            "list_offset_float",
            "invalid JSON: json: cannot unmarshal number 1.5 into Go struct field JSApiConsumersRequest.offset of type int",
        ),
        (
            "list_array",
            "invalid JSON: json: cannot unmarshal array into Go value of type server.JSApiConsumersRequest",
        ),
        ("missing_bad_json", "invalid JSON: unexpected EOF"),
    ] {
        assert_eq!(
            event[field]["error"]["description"],
            json!(description),
            "S107 {field}"
        );
    }
    assert_eq!(
        event["list_array"]["type"],
        json!("io.nats.jetstream.api.v1.consumer_list_response")
    );
    assert_eq!(
        event["missing_bad_json"]["type"],
        json!("io.nats.jetstream.api.v1.consumer_names_response")
    );
    assert_eq!(event["missing_valid"]["error"]["code"], json!(404));
    assert_eq!(event["missing_valid"]["error"]["err_code"], json!(10059));
    assert_eq!(
        event["missing_valid"]["error"]["description"],
        json!("stream not found")
    );
    assert_eq!(event["missing_valid"]["consumers"], json!([]));

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S107");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s107_consumer_page_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate CONSUMER.NAMES/LIST validation differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S107 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_consumer_empty_request_validation_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-empty-request-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S108 empty request server");
    let candidate_events = s108_empty_request_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    for (field, response_type) in [
        (
            "info_invalid_json",
            "io.nats.jetstream.api.v1.consumer_info_response",
        ),
        (
            "info_object",
            "io.nats.jetstream.api.v1.consumer_info_response",
        ),
        (
            "info_array",
            "io.nats.jetstream.api.v1.consumer_info_response",
        ),
        (
            "info_null",
            "io.nats.jetstream.api.v1.consumer_info_response",
        ),
        (
            "info_space",
            "io.nats.jetstream.api.v1.consumer_info_response",
        ),
        (
            "delete_invalid_json",
            "io.nats.jetstream.api.v1.consumer_delete_response",
        ),
        (
            "delete_object",
            "io.nats.jetstream.api.v1.consumer_delete_response",
        ),
        (
            "delete_array",
            "io.nats.jetstream.api.v1.consumer_delete_response",
        ),
        (
            "delete_null",
            "io.nats.jetstream.api.v1.consumer_delete_response",
        ),
        (
            "delete_space",
            "io.nats.jetstream.api.v1.consumer_delete_response",
        ),
        (
            "stream_delete_invalid_json",
            "io.nats.jetstream.api.v1.stream_delete_response",
        ),
        (
            "stream_delete_object",
            "io.nats.jetstream.api.v1.stream_delete_response",
        ),
        (
            "stream_delete_array",
            "io.nats.jetstream.api.v1.stream_delete_response",
        ),
        (
            "stream_delete_null",
            "io.nats.jetstream.api.v1.stream_delete_response",
        ),
    ] {
        assert_eq!(event[field]["type"], json!(response_type), "S108 {field}");
        assert_eq!(event[field]["error"]["code"], json!(400), "S108 {field}");
        assert_eq!(
            event[field]["error"]["err_code"],
            json!(10038),
            "S108 {field}"
        );
        assert_eq!(
            event[field]["error"]["description"],
            json!("expected an empty request payload"),
            "S108 {field}"
        );
    }
    for field in ["info_empty", "info_empty_object", "info_whitespace_object"] {
        assert_eq!(
            event[field],
            json!({
                "type": "io.nats.jetstream.api.v1.consumer_info_response",
                "name": "C1",
                "stream_name": "S108",
                "durable": "C1",
            }),
            "S108 {field}"
        );
    }
    assert_eq!(event["info_still_present"], event["info_empty"]);
    for field in [
        "delete_empty",
        "delete_empty_object",
        "delete_whitespace_object",
        "stream_delete_empty",
        "stream_delete_empty_object",
        "stream_delete_whitespace_object",
    ] {
        assert_eq!(event[field]["success"], json!(true), "S108 {field}");
    }
    assert_eq!(event["names_after_delete"]["consumers"], json!([]));

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S108");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s108_empty_request_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate empty-request validation differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S108 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s109_direct_get_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s109-direct-get")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S109 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    for (name, subject, allow_direct) in [("S109", "s109.>", true), ("S109ND", "s109nd.>", false)] {
        jetstream
            .create_stream(async_nats::jetstream::stream::Config {
                name: name.to_owned(),
                subjects: vec![subject.to_owned()],
                allow_direct,
                storage: async_nats::jetstream::stream::StorageType::Memory,
                ..Default::default()
            })
            .await
            .expect("official async-nats S109 create stream");
    }
    for (subject, payload) in [
        ("s109.a", "one"),
        ("s109.b", "two"),
        ("s109.a", "three"),
        ("s109nd.a", "disabled"),
    ] {
        client
            .publish(subject, Bytes::copy_from_slice(payload.as_bytes()))
            .await
            .expect("official async-nats S109 publish");
    }
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("X-S109", "keep");
    client
        .publish_with_headers("s109.h", headers, Bytes::from_static(b"with-header"))
        .await
        .expect("official async-nats S109 publish with headers");
    client
        .flush()
        .await
        .expect("official async-nats S109 flush");

    let no_suffix = "$JS.API.DIRECT.GET.S109";
    let suffix_a = "$JS.API.DIRECT.GET.S109.s109.a";
    let suffix_header = "$JS.API.DIRECT.GET.S109.s109.h";
    let missing = "$JS.API.DIRECT.GET.S109MISSING";
    let disabled = "$JS.API.DIRECT.GET.S109ND";
    let cases = [
        ("no_suffix_empty", no_suffix, ""),
        ("no_suffix_empty_object", no_suffix, "{}"),
        ("no_suffix_zero_seq", no_suffix, r#"{"seq":0}"#),
        ("no_suffix_batch_only", no_suffix, r#"{"batch":1}"#),
        ("no_suffix_max_bytes_only", no_suffix, r#"{"max_bytes":1}"#),
        ("no_suffix_null", no_suffix, "null"),
        (
            "no_suffix_empty_strings",
            no_suffix,
            r#"{"last_by_subj":"","next_by_subj":""}"#,
        ),
        ("no_suffix_space", no_suffix, " "),
        ("no_suffix_truncated", no_suffix, "{"),
        ("no_suffix_seq_string", no_suffix, r#"{"seq":"1"}"#),
        ("no_suffix_seq_negative", no_suffix, r#"{"seq":-1}"#),
        ("no_suffix_seq_fraction", no_suffix, r#"{"seq":1.5}"#),
        ("no_suffix_array", no_suffix, "[]"),
        ("no_suffix_string", no_suffix, "\"x\""),
        ("no_suffix_number", no_suffix, "1"),
        (
            "no_suffix_max_bytes_string",
            no_suffix,
            r#"{"seq":1,"max_bytes":"1"}"#,
        ),
        (
            "no_suffix_start_time_invalid",
            no_suffix,
            r#"{"seq":1,"start_time":"not-time"}"#,
        ),
        (
            "no_suffix_last_next",
            no_suffix,
            r#"{"last_by_subj":"s109.a","next_by_subj":"s109.b"}"#,
        ),
        (
            "no_suffix_seq_last",
            no_suffix,
            r#"{"seq":1,"last_by_subj":"s109.a"}"#,
        ),
        (
            "no_suffix_seq_start",
            no_suffix,
            r#"{"seq":1,"start_time":"2026-12-29T00:00:00Z"}"#,
        ),
        (
            "no_suffix_last_batch",
            no_suffix,
            r#"{"last_by_subj":"s109.a","batch":1}"#,
        ),
        (
            "no_suffix_last_multi",
            no_suffix,
            r#"{"last_by_subj":"s109.a","multi_last":["s109.a"]}"#,
        ),
        (
            "no_suffix_next_multi",
            no_suffix,
            r#"{"next_by_subj":"s109.a","multi_last":["s109.a"]}"#,
        ),
        (
            "no_suffix_up_to_conflict",
            no_suffix,
            r#"{"seq":1,"up_to_seq":1,"up_to_time":"2026-12-29T00:00:00Z"}"#,
        ),
        ("no_suffix_seq", no_suffix, r#"{"seq":1}"#),
        (
            "no_suffix_unknown",
            no_suffix,
            r#"{"seq":1,"unknown":true}"#,
        ),
        (
            "no_suffix_next",
            no_suffix,
            r#"{"seq":1,"next_by_subj":"s109.b"}"#,
        ),
        ("no_suffix_last", no_suffix, r#"{"last_by_subj":"s109.a"}"#),
        ("no_suffix_no_hdr", no_suffix, r#"{"seq":3,"no_hdr":true}"#),
        ("suffix_empty", suffix_a, ""),
        ("suffix_empty_object", suffix_a, "{}"),
        ("suffix_null", suffix_a, "null"),
        ("suffix_max_bytes", suffix_a, r#"{"max_bytes":1}"#),
        ("suffix_unknown", suffix_a, r#"{"unknown":true}"#),
        ("suffix_no_hdr", suffix_a, r#"{"no_hdr":true}"#),
        ("suffix_truncated", suffix_a, "{"),
        ("suffix_seq_string", suffix_a, r#"{"seq":"1"}"#),
        ("suffix_batch_string", suffix_a, r#"{"batch":"1"}"#),
        ("suffix_no_hdr_string", suffix_a, r#"{"no_hdr":"yes"}"#),
        ("suffix_max_bytes_string", suffix_a, r#"{"max_bytes":"1"}"#),
        (
            "suffix_start_time_invalid",
            suffix_a,
            r#"{"start_time":"not-time"}"#,
        ),
        ("suffix_seq", suffix_a, r#"{"seq":1}"#),
        ("suffix_last", suffix_a, r#"{"last_by_subj":"s109.a"}"#),
        ("suffix_next", suffix_a, r#"{"next_by_subj":"s109.b"}"#),
        ("suffix_batch", suffix_a, r#"{"batch":1}"#),
        (
            "suffix_start",
            suffix_a,
            r#"{"start_time":"2026-12-29T00:00:00Z"}"#,
        ),
        ("suffix_multi", suffix_a, r#"{"multi_last":["s109.a"]}"#),
        ("suffix_up_to_seq", suffix_a, r#"{"up_to_seq":1}"#),
        (
            "suffix_up_to_time",
            suffix_a,
            r#"{"up_to_time":"2026-12-29T00:00:00Z"}"#,
        ),
        ("suffix_header", suffix_header, ""),
        ("suffix_header_no_hdr", suffix_header, r#"{"no_hdr":true}"#),
        ("missing_stream", missing, r#"{"seq":1}"#),
        ("missing_stream_malformed", missing, "{"),
        ("disabled_stream", disabled, r#"{"seq":1}"#),
    ];
    let mut outcomes = serde_json::Map::new();
    for (name, subject, payload) in cases {
        outcomes.insert(
            name.to_owned(),
            s109_direct_get_outcome(&client, subject, payload).await,
        );
    }
    vec![Value::Object(outcomes)]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_get_request_validation_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-direct-get-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S109 direct get server");
    let candidate_events = s109_direct_get_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    for field in [
        "no_suffix_empty",
        "no_suffix_empty_object",
        "no_suffix_zero_seq",
        "no_suffix_batch_only",
        "no_suffix_max_bytes_only",
        "no_suffix_null",
        "no_suffix_empty_strings",
    ] {
        assert_eq!(event[field]["status"], json!("408"), "S109 {field}");
        assert_eq!(
            event[field]["description"],
            json!("Empty Request"),
            "S109 {field}"
        );
    }
    for field in [
        "no_suffix_space",
        "no_suffix_truncated",
        "no_suffix_seq_string",
        "no_suffix_seq_negative",
        "no_suffix_seq_fraction",
        "no_suffix_array",
        "no_suffix_string",
        "no_suffix_number",
        "no_suffix_max_bytes_string",
        "no_suffix_start_time_invalid",
        "suffix_truncated",
        "suffix_seq_string",
        "suffix_batch_string",
        "suffix_no_hdr_string",
        "suffix_max_bytes_string",
        "suffix_start_time_invalid",
    ] {
        assert_eq!(event[field]["status"], json!("408"), "S109 {field}");
        assert_eq!(
            event[field]["description"],
            json!("Malformed Request"),
            "S109 {field}"
        );
    }
    for field in [
        "no_suffix_last_next",
        "no_suffix_seq_last",
        "no_suffix_seq_start",
        "no_suffix_last_batch",
        "no_suffix_last_multi",
        "no_suffix_next_multi",
        "no_suffix_up_to_conflict",
        "suffix_seq",
        "suffix_last",
        "suffix_next",
        "suffix_batch",
        "suffix_start",
        "suffix_multi",
        "suffix_up_to_seq",
        "suffix_up_to_time",
    ] {
        assert_eq!(event[field]["status"], json!("408"), "S109 {field}");
        assert_eq!(
            event[field]["description"],
            json!("Bad Request"),
            "S109 {field}"
        );
    }
    for field in [
        "no_suffix_seq",
        "no_suffix_unknown",
        "no_suffix_next",
        "no_suffix_last",
        "suffix_empty",
        "suffix_empty_object",
        "suffix_null",
        "suffix_max_bytes",
        "suffix_unknown",
    ] {
        assert!(
            event[field]["status"].is_null(),
            "S109 {field}: {}",
            event[field]
        );
        assert!(event[field]["description"].is_null(), "S109 {field}");
        assert_eq!(event[field]["has_headers"], json!(true), "S109 {field}");
        assert_eq!(event[field]["nats_stream"], json!("S109"), "S109 {field}");
    }
    assert_eq!(event["no_suffix_seq"]["payload"], json!("one"));
    assert_eq!(event["no_suffix_seq"]["nats_sequence"], json!("1"));
    assert_eq!(event["no_suffix_unknown"]["payload"], json!("one"));
    assert_eq!(event["no_suffix_next"]["payload"], json!("two"));
    assert_eq!(event["no_suffix_next"]["nats_subject"], json!("s109.b"));
    assert_eq!(event["no_suffix_next"]["nats_sequence"], json!("2"));
    for field in [
        "no_suffix_last",
        "suffix_empty",
        "suffix_empty_object",
        "suffix_null",
        "suffix_max_bytes",
        "suffix_unknown",
    ] {
        assert_eq!(event[field]["payload"], json!("three"), "S109 {field}");
        assert_eq!(event[field]["nats_sequence"], json!("3"), "S109 {field}");
        assert_eq!(
            event[field]["nats_subject"],
            json!("s109.a"),
            "S109 {field}"
        );
    }
    for field in ["no_suffix_no_hdr", "suffix_no_hdr"] {
        assert_eq!(event[field]["payload"], json!("three"), "S109 {field}");
        assert!(event[field]["status"].is_null(), "S109 {field}");
        assert_eq!(event[field]["has_headers"], json!(false), "S109 {field}");
        assert!(event[field]["nats_stream"].is_null(), "S109 {field}");
    }
    assert_eq!(event["suffix_header"]["payload"], json!("with-header"));
    assert_eq!(event["suffix_header"]["nats_sequence"], json!("4"));
    assert_eq!(event["suffix_header"]["x_s109"], json!("keep"));
    assert_eq!(
        event["suffix_header_no_hdr"]["payload"],
        json!("with-header")
    );
    assert_eq!(event["suffix_header_no_hdr"]["has_headers"], json!(false));
    assert!(event["suffix_header_no_hdr"]["x_s109"].is_null());
    for field in [
        "missing_stream",
        "missing_stream_malformed",
        "disabled_stream",
    ] {
        assert_eq!(
            event[field]["request_error"],
            json!("no responders"),
            "S109 {field}"
        );
    }

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S109");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s109_direct_get_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate direct get validation differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S109 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s110_stream_info_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s110-stream-info")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S110 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S110".to_owned(),
            subjects: vec!["s110.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S110 create stream");
    for (subject, payload) in [
        ("s110.a", "a-one"),
        ("s110.a", "a-two"),
        ("s110.b", "b-one"),
        ("s110.a", "a-three"),
        ("s110.c", "c-one"),
    ] {
        jetstream
            .publish(subject, Bytes::copy_from_slice(payload.as_bytes()))
            .await
            .expect("official async-nats S110 publish")
            .await
            .expect("official async-nats S110 publish ack");
    }
    stream
        .delete_message(2)
        .await
        .expect("official async-nats S110 delete seq2");

    let mut typed_subjects = BTreeMap::new();
    let mut subjects = stream
        .info_with_subjects("s110.>")
        .await
        .expect("official async-nats S110 info_with_subjects");
    while let Some((subject, count)) = subjects
        .try_next()
        .await
        .expect("official async-nats S110 typed subjects page")
    {
        typed_subjects.insert(subject, count);
    }

    let info = "$JS.API.STREAM.INFO.S110";
    let missing = "$JS.API.STREAM.INFO.S110MISSING";
    let cases = [
        ("default_empty", info, ""),
        ("default_empty_object", info, "{}"),
        ("default_non_json", info, "not-json"),
        ("default_offset_only", info, r#"{"offset":1}"#),
        ("filter_a", info, r#"{"subjects_filter":"s110.a"}"#),
        ("filter_all", info, r#"{"subjects_filter":"s110.>"}"#),
        ("filter_star", info, r#"{"subjects_filter":"s110.*"}"#),
        ("filter_none", info, r#"{"subjects_filter":"s110.nope"}"#),
        (
            "filter_wildcard_no_match",
            info,
            r#"{"subjects_filter":"s110.a.>"}"#,
        ),
        (
            "filter_a_offset1",
            info,
            r#"{"subjects_filter":"s110.a","offset":1}"#,
        ),
        (
            "filter_all_offset1",
            info,
            r#"{"subjects_filter":"s110.>","offset":1}"#,
        ),
        (
            "filter_all_offset2",
            info,
            r#"{"subjects_filter":"s110.>","offset":2}"#,
        ),
        (
            "filter_all_offset10",
            info,
            r#"{"subjects_filter":"s110.>","offset":10}"#,
        ),
        (
            "filter_all_offset_negative",
            info,
            r#"{"subjects_filter":"s110.>","offset":-1}"#,
        ),
        ("filter_empty", info, r#"{"subjects_filter":""}"#),
        ("filter_null", info, r#"{"subjects_filter":null}"#),
        (
            "filter_empty_offset1",
            info,
            r#"{"subjects_filter":"","offset":1}"#,
        ),
        ("deleted_true", info, r#"{"deleted_details":true}"#),
        ("deleted_false", info, r#"{"deleted_details":false}"#),
        (
            "deleted_filter_offset1",
            info,
            r#"{"deleted_details":true,"subjects_filter":"s110.>","offset":1}"#,
        ),
        (
            "deleted_filter_a",
            info,
            r#"{"deleted_details":true,"subjects_filter":"s110.a"}"#,
        ),
        ("mixed_case_filter", info, r#"{"Subjects_Filter":"s110.a"}"#),
        (
            "unknown_strict",
            info,
            r#"{"subjects_filter":"s110.a","unknown":true}"#,
        ),
        ("offset_string", info, r#"{"offset":"1"}"#),
        ("offset_fraction", info, r#"{"offset":1.5}"#),
        ("offset_overflow", info, r#"{"offset":9223372036854775808}"#),
        ("deleted_string", info, r#"{"deleted_details":"true"}"#),
        ("filter_number", info, r#"{"subjects_filter":1}"#),
        ("array", info, "[]"),
        ("truncated", info, "{"),
        ("missing_bad_json", missing, "{"),
        ("missing_unknown", missing, r#"{"unknown":true}"#),
        ("missing_type", missing, r#"{"offset":"1"}"#),
        ("missing_empty_object", missing, "{}"),
    ];
    let mut outcomes = serde_json::Map::new();
    for (name, subject, payload) in cases {
        outcomes.insert(
            name.to_owned(),
            s110_stream_info_outcome(&client, subject, payload).await,
        );
    }
    vec![json!({
        "typed_subjects": typed_subjects,
        "requests": Value::Object(outcomes),
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_info_subject_filter_deleted_details_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-stream-info-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S110 stream info server");
    let candidate_events = s110_stream_info_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    let requests = &event["requests"];
    assert_eq!(
        event["typed_subjects"],
        json!({"s110.a": 2, "s110.b": 1, "s110.c": 1})
    );
    for field in [
        "default_empty",
        "default_empty_object",
        "default_non_json",
        "default_offset_only",
    ] {
        assert_eq!(requests[field]["total"], json!(0), "S110 {field}");
        assert_eq!(requests[field]["offset"], json!(0), "S110 {field}");
        assert_eq!(requests[field]["limit"], json!(0), "S110 {field}");
        assert_eq!(
            requests[field]["state"]["messages"],
            json!(4),
            "S110 {field}"
        );
        assert_eq!(
            requests[field]["state"]["first_seq"],
            json!(1),
            "S110 {field}"
        );
        assert_eq!(
            requests[field]["state"]["last_seq"],
            json!(5),
            "S110 {field}"
        );
        assert!(
            requests[field]["state"]["subjects"].is_null(),
            "S110 {field}"
        );
        assert!(
            requests[field]["state"]["deleted"].is_null(),
            "S110 {field}"
        );
    }
    let all_subjects = json!({"s110.a": 2, "s110.b": 1, "s110.c": 1});
    for field in ["filter_all", "filter_star"] {
        assert_eq!(requests[field]["total"], json!(3), "S110 {field}");
        assert_eq!(requests[field]["offset"], json!(0), "S110 {field}");
        assert_eq!(requests[field]["limit"], json!(100000), "S110 {field}");
        assert_eq!(
            requests[field]["state"]["subjects"], all_subjects,
            "S110 {field}"
        );
        assert!(
            requests[field]["state"]["deleted"].is_null(),
            "S110 {field}"
        );
    }
    for field in ["filter_none", "filter_wildcard_no_match"] {
        assert_eq!(requests[field]["total"], json!(0), "S110 {field}");
        assert_eq!(requests[field]["limit"], json!(0), "S110 {field}");
        assert!(
            requests[field]["state"]["subjects"].is_null(),
            "S110 {field}"
        );
    }
    for field in ["filter_a", "mixed_case_filter"] {
        assert_eq!(requests[field]["total"], json!(1), "S110 {field}");
        assert_eq!(requests[field]["offset"], json!(0), "S110 {field}");
        assert_eq!(requests[field]["limit"], json!(100000), "S110 {field}");
        assert_eq!(
            requests[field]["state"]["subjects"],
            json!({"s110.a": 2}),
            "S110 {field}"
        );
    }
    assert!(requests["filter_a_offset1"]["state"]["subjects"].is_null());
    assert_eq!(requests["filter_a_offset1"]["offset"], json!(1));
    assert_eq!(
        requests["filter_all_offset1"]["state"]["subjects"],
        json!({"s110.b": 1, "s110.c": 1})
    );
    assert_eq!(requests["filter_all_offset1"]["offset"], json!(1));
    assert_eq!(
        requests["filter_all_offset2"]["state"]["subjects"],
        json!({"s110.c": 1})
    );
    assert_eq!(requests["filter_all_offset10"]["total"], json!(3));
    assert_eq!(requests["filter_all_offset10"]["offset"], json!(10));
    assert_eq!(requests["filter_all_offset10"]["limit"], json!(100000));
    assert!(requests["filter_all_offset10"]["state"]["subjects"].is_null());
    assert_eq!(requests["filter_all_offset_negative"]["offset"], json!(0));
    assert_eq!(
        requests["filter_all_offset_negative"]["state"]["subjects"],
        all_subjects
    );
    for field in ["filter_empty", "filter_null", "filter_empty_offset1"] {
        assert_eq!(requests[field]["total"], json!(0), "S110 {field}");
        assert_eq!(requests[field]["offset"], json!(0), "S110 {field}");
        assert_eq!(requests[field]["limit"], json!(0), "S110 {field}");
        assert!(
            requests[field]["state"]["subjects"].is_null(),
            "S110 {field}"
        );
    }
    assert_eq!(
        requests["deleted_true"]["state"]["deleted"],
        json!([2]),
        "S110 deleted_true"
    );
    assert_eq!(requests["deleted_true"]["total"], json!(0));
    assert!(requests["deleted_true"]["state"]["subjects"].is_null());
    assert!(requests["deleted_false"]["state"]["deleted"].is_null());
    assert_eq!(
        requests["deleted_filter_offset1"]["state"]["deleted"],
        json!([2])
    );
    assert_eq!(
        requests["deleted_filter_offset1"]["state"]["subjects"],
        json!({"s110.b": 1, "s110.c": 1})
    );
    assert_eq!(requests["deleted_filter_offset1"]["offset"], json!(1));
    assert_eq!(requests["deleted_filter_a"]["state"]["deleted"], json!([2]));
    assert_eq!(
        requests["deleted_filter_a"]["state"]["subjects"],
        json!({"s110.a": 2})
    );
    for (field, description) in [
        (
            "unknown_strict",
            "invalid JSON: json: unknown field \"unknown\"",
        ),
        (
            "offset_string",
            "invalid JSON: json: cannot unmarshal string into Go struct field JSApiStreamInfoRequest.offset of type int",
        ),
        (
            "offset_fraction",
            "invalid JSON: json: cannot unmarshal number 1.5 into Go struct field JSApiStreamInfoRequest.offset of type int",
        ),
        (
            "offset_overflow",
            "invalid JSON: json: cannot unmarshal number 9223372036854775808 into Go struct field JSApiStreamInfoRequest.offset of type int",
        ),
        (
            "deleted_string",
            "invalid JSON: json: cannot unmarshal string into Go struct field JSApiStreamInfoRequest.deleted_details of type bool",
        ),
        (
            "filter_number",
            "invalid JSON: json: cannot unmarshal number into Go struct field JSApiStreamInfoRequest.subjects_filter of type string",
        ),
        (
            "array",
            "invalid JSON: json: cannot unmarshal array into Go value of type server.JSApiStreamInfoRequest",
        ),
        ("truncated", "invalid JSON: unexpected EOF"),
        ("missing_bad_json", "invalid JSON: unexpected EOF"),
        (
            "missing_unknown",
            "invalid JSON: json: unknown field \"unknown\"",
        ),
        (
            "missing_type",
            "invalid JSON: json: cannot unmarshal string into Go struct field JSApiStreamInfoRequest.offset of type int",
        ),
    ] {
        assert_eq!(
            requests[field]["type"],
            json!("io.nats.jetstream.api.v1.stream_info_response"),
            "S110 {field}"
        );
        assert_eq!(requests[field]["error"]["code"], json!(400), "S110 {field}");
        assert_eq!(
            requests[field]["error"]["err_code"],
            json!(10025),
            "S110 {field}"
        );
        assert_eq!(
            requests[field]["error"]["description"],
            json!(description),
            "S110 {field}"
        );
        assert_eq!(requests[field]["total"], json!(0), "S110 {field}");
        assert_eq!(requests[field]["offset"], json!(0), "S110 {field}");
        assert_eq!(requests[field]["limit"], json!(0), "S110 {field}");
    }
    assert_eq!(
        requests["missing_empty_object"]["error"],
        json!({"code": 404, "err_code": 10059, "description": "stream not found"})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S110");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s110_stream_info_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate STREAM.INFO subjects/deleted details differ from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S110 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s111_direct_get_batch_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s111-direct-batch")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S111 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S111".to_owned(),
            subjects: vec!["s111.>".to_owned()],
            allow_direct: true,
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S111 create stream");
    for (subject, payload) in [
        ("s111.a", "one"),
        ("s111.b", "two"),
        ("s111.a", "three"),
        ("s111.b", "four"),
        ("s111.a", "five"),
    ] {
        jetstream
            .publish(
                subject.to_owned(),
                Bytes::copy_from_slice(payload.as_bytes()),
            )
            .await
            .expect("official async-nats S111 publish")
            .await
            .expect("official async-nats S111 publish ack");
    }
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("X-S111", "keep");
    jetstream
        .publish_with_headers("s111.b".to_owned(), headers, Bytes::from_static(b"six"))
        .await
        .expect("official async-nats S111 publish with headers")
        .await
        .expect("official async-nats S111 publish with headers ack");
    client
        .flush()
        .await
        .expect("official async-nats S111 flush");
    stream
        .delete_message(2)
        .await
        .expect("official async-nats S111 delete seq2");

    let subject = "$JS.API.DIRECT.GET.S111";
    let cases = [
        ("batch_two", r#"{"seq":1,"batch":2}"#),
        ("batch_all", r#"{"seq":1,"batch":10}"#),
        ("next_subject", r#"{"next_by_subj":"s111.a","batch":10}"#),
        ("seq_next", r#"{"seq":3,"next_by_subj":"s111.a","batch":2}"#),
        ("max_bytes_one", r#"{"seq":1,"batch":2,"max_bytes":8}"#),
        ("max_bytes_three", r#"{"seq":1,"batch":3,"max_bytes":100}"#),
        ("batch_one", r#"{"seq":1,"batch":1}"#),
        ("batch_headers", r#"{"seq":4,"batch":3}"#),
        ("batch_no_hdr", r#"{"seq":1,"batch":2,"no_hdr":true}"#),
        ("batch_no_hdr_all", r#"{"seq":1,"batch":10,"no_hdr":true}"#),
        ("batch_missing", r#"{"seq":999,"batch":2}"#),
        ("next_missing", r#"{"next_by_subj":"s111.zzz","batch":2}"#),
        ("batch_negative", r#"{"seq":1,"batch":-1}"#),
    ];
    let mut outcomes = serde_json::Map::new();
    for (name, payload) in cases {
        outcomes.insert(
            name.to_owned(),
            Value::Array(s111_direct_get_frames(&client, subject, payload).await),
        );
    }
    vec![Value::Object(outcomes)]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_get_batch_and_eob_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-direct-batch-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S111 direct batch server");
    let candidate_events = s111_direct_get_batch_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    let frames = |field: &str| event[field].as_array().expect("S111 frame array");
    let message_payloads = |field: &str| {
        frames(field)
            .iter()
            .filter(|frame| frame["status"].is_null())
            .map(|frame| frame["payload"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    for field in [
        "batch_two",
        "batch_all",
        "next_subject",
        "seq_next",
        "max_bytes_one",
        "max_bytes_three",
        "batch_one",
        "batch_headers",
        "batch_no_hdr",
        "batch_no_hdr_all",
        "batch_missing",
        "next_missing",
        "batch_negative",
    ] {
        assert!(
            frames(field)
                .iter()
                .all(|frame| frame.get("timeout").is_none()),
            "S111 {field} timed out"
        );
    }

    let batch_two = frames("batch_two");
    assert_eq!(batch_two.len(), 3);
    assert_eq!(batch_two[0]["payload"], json!("one"));
    assert_eq!(batch_two[0]["nats_sequence"], json!("1"));
    assert_eq!(batch_two[0]["nats_num_pending"], json!("4"));
    assert_eq!(batch_two[0]["nats_last_sequence"], json!("0"));
    assert_eq!(batch_two[1]["payload"], json!("three"));
    assert_eq!(batch_two[1]["nats_sequence"], json!("3"));
    assert_eq!(batch_two[1]["nats_num_pending"], json!("3"));
    assert_eq!(batch_two[1]["nats_last_sequence"], json!("1"));
    assert_eq!(batch_two[2]["status"], json!("204"));
    assert_eq!(batch_two[2]["description"], json!("EOB"));
    assert_eq!(batch_two[2]["nats_num_pending"], json!("3"));
    assert_eq!(batch_two[2]["nats_last_sequence"], json!("3"));

    assert_eq!(
        message_payloads("batch_all"),
        vec!["one", "three", "four", "five", "six"]
    );
    let batch_all = frames("batch_all");
    assert_eq!(batch_all.len(), 6);
    assert_eq!(batch_all[4]["nats_sequence"], json!("6"));
    assert_eq!(batch_all[4]["x_s111"], json!("keep"));
    assert_eq!(batch_all[5]["status"], json!("204"));
    assert_eq!(batch_all[5]["nats_num_pending"], json!("0"));
    assert_eq!(batch_all[5]["nats_last_sequence"], json!("6"));

    let next_subject = frames("next_subject");
    assert_eq!(
        message_payloads("next_subject"),
        vec!["one", "three", "five"]
    );
    assert_eq!(next_subject.len(), 4);
    assert_eq!(next_subject[0]["nats_num_pending"], json!("2"));
    assert_eq!(next_subject[1]["nats_num_pending"], json!("1"));
    assert_eq!(next_subject[2]["nats_num_pending"], json!("0"));
    assert_eq!(next_subject[3]["status"], json!("204"));
    assert_eq!(next_subject[3]["nats_last_sequence"], json!("5"));

    assert_eq!(message_payloads("seq_next"), vec!["three", "five"]);
    let seq_next = frames("seq_next");
    assert_eq!(seq_next.len(), 3);
    assert_eq!(seq_next[0]["nats_num_pending"], json!("1"));
    assert_eq!(seq_next[1]["nats_num_pending"], json!("0"));
    assert_eq!(seq_next[2]["nats_num_pending"], json!("0"));
    assert_eq!(seq_next[2]["nats_last_sequence"], json!("5"));

    assert_eq!(message_payloads("max_bytes_one"), vec!["one"]);
    assert_eq!(frames("max_bytes_one").len(), 2);
    assert_eq!(frames("max_bytes_one")[1]["nats_num_pending"], json!("4"));
    assert_eq!(frames("max_bytes_one")[1]["nats_last_sequence"], json!("1"));
    assert_eq!(
        message_payloads("max_bytes_three"),
        vec!["one", "three", "four"]
    );
    assert_eq!(frames("max_bytes_three").len(), 4);
    assert_eq!(frames("max_bytes_three")[3]["nats_num_pending"], json!("2"));
    assert_eq!(
        frames("max_bytes_three")[3]["nats_last_sequence"],
        json!("4")
    );

    assert_eq!(message_payloads("batch_one"), vec!["one"]);
    assert_eq!(frames("batch_one").len(), 2);
    assert_eq!(frames("batch_one")[1]["status"], json!("204"));
    assert_eq!(frames("batch_one")[1]["nats_last_sequence"], json!("1"));

    assert_eq!(
        message_payloads("batch_headers"),
        vec!["four", "five", "six"]
    );
    let batch_headers = frames("batch_headers");
    assert_eq!(batch_headers.len(), 4);
    assert!(batch_headers[0]["x_s111"].is_null());
    assert!(batch_headers[1]["x_s111"].is_null());
    assert_eq!(batch_headers[2]["x_s111"], json!("keep"));
    assert_eq!(batch_headers[3]["nats_last_sequence"], json!("6"));

    let batch_no_hdr = frames("batch_no_hdr");
    assert_eq!(message_payloads("batch_no_hdr"), vec!["one", "three"]);
    assert_eq!(batch_no_hdr.len(), 3);
    for frame in &batch_no_hdr[..2] {
        assert!(frame["status"].is_null());
        assert_eq!(frame["has_headers"], json!(false));
        assert!(frame["nats_stream"].is_null());
    }
    assert_eq!(batch_no_hdr[2]["status"], json!("204"));
    assert_eq!(batch_no_hdr[2]["has_headers"], json!(true));
    assert_eq!(batch_no_hdr[2]["nats_num_pending"], json!("5"));

    let batch_no_hdr_all = frames("batch_no_hdr_all");
    assert_eq!(
        message_payloads("batch_no_hdr_all"),
        vec!["one", "three", "four", "five", "six"]
    );
    assert_eq!(batch_no_hdr_all.len(), 6);
    assert!(
        batch_no_hdr_all[..5]
            .iter()
            .all(|frame| frame["has_headers"] == json!(false))
    );
    assert_eq!(batch_no_hdr_all[5]["status"], json!("204"));

    for field in ["batch_missing", "next_missing"] {
        assert_eq!(frames(field).len(), 1, "S111 {field}");
        assert_eq!(frames(field)[0]["status"], json!("404"), "S111 {field}");
        assert_eq!(
            frames(field)[0]["description"],
            json!("Message Not Found"),
            "S111 {field}"
        );
    }
    let batch_negative = frames("batch_negative");
    assert_eq!(batch_negative.len(), 1);
    assert_eq!(batch_negative[0]["status"], json!("204"));
    assert_eq!(batch_negative[0]["nats_num_pending"], json!("5"));
    assert_eq!(batch_negative[0]["nats_last_sequence"], json!("0"));

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S111");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s111_direct_get_batch_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate direct get batch/EOB differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S111 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s112_direct_get_start_time_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s112-direct-start-time")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S112 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S112".to_owned(),
            subjects: vec!["s112.>".to_owned()],
            allow_direct: true,
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S112 create stream");
    for (subject, payload) in [
        ("s112.a", "one"),
        ("s112.b", "two"),
        ("s112.a", "three"),
        ("s112.b", "four"),
        ("s112.a", "five"),
    ] {
        jetstream
            .publish(
                subject.to_owned(),
                Bytes::copy_from_slice(payload.as_bytes()),
            )
            .await
            .expect("official async-nats S112 publish")
            .await
            .expect("official async-nats S112 publish ack");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    client
        .flush()
        .await
        .expect("official async-nats S112 flush");

    let t1 = s112_message_time(&client, "S112", 1).await;
    let t2 = s112_message_time(&client, "S112", 2).await;
    let t3 = s112_message_time(&client, "S112", 3).await;
    let t4 = s112_message_time(&client, "S112", 4).await;
    let t5 = s112_message_time(&client, "S112", 5).await;
    let subject = "$JS.API.DIRECT.GET.S112";
    let single_cases = [
        ("start_t1", json!({"start_time": t1}).to_string()),
        ("start_t2", json!({"start_time": t2}).to_string()),
        ("start_t3", json!({"start_time": t3}).to_string()),
        ("start_t5", json!({"start_time": t5}).to_string()),
        (
            "start_t2_next_a",
            json!({"start_time": t2, "next_by_subj": "s112.a"}).to_string(),
        ),
        (
            "start_t3_next_b",
            json!({"start_time": t3, "next_by_subj": "s112.b"}).to_string(),
        ),
        (
            "start_t3_no_hdr",
            json!({"start_time": t3, "no_hdr": true}).to_string(),
        ),
        (
            "start_future",
            json!({"start_time": "2099-01-01T00:00:00Z"}).to_string(),
        ),
        (
            "start_invalid",
            json!({"start_time": "not-time"}).to_string(),
        ),
    ];
    let mut single = serde_json::Map::new();
    for (name, payload) in single_cases {
        single.insert(
            name.to_owned(),
            s109_direct_get_outcome(&client, subject, &payload).await,
        );
    }
    let batch_cases = [
        (
            "batch_from_t1",
            json!({"start_time": t1, "batch": 2}).to_string(),
        ),
        (
            "batch_from_t4",
            json!({"start_time": t4, "batch": 2}).to_string(),
        ),
        (
            "batch_from_t5",
            json!({"start_time": t5, "batch": 2}).to_string(),
        ),
        (
            "batch_from_t3_no_hdr",
            json!({"start_time": t3, "batch": 2, "no_hdr": true}).to_string(),
        ),
        (
            "batch_future",
            json!({"start_time": "2099-01-01T00:00:00Z", "batch": 2}).to_string(),
        ),
    ];
    let mut batch = serde_json::Map::new();
    for (name, payload) in batch_cases {
        batch.insert(
            name.to_owned(),
            Value::Array(s111_direct_get_frames(&client, subject, &payload).await),
        );
    }
    vec![json!({
        "single": Value::Object(single),
        "batch": Value::Object(batch),
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_get_start_time_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-direct-start-time-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S112 direct start time server");
    let candidate_events = s112_direct_get_start_time_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    let single = &event["single"];
    for (field, payload, sequence) in [
        ("start_t1", "one", "1"),
        ("start_t2", "two", "2"),
        ("start_t3", "three", "3"),
        ("start_t5", "five", "5"),
        ("start_t2_next_a", "three", "3"),
        ("start_t3_next_b", "four", "4"),
    ] {
        assert_eq!(single[field]["payload"], json!(payload), "S112 {field}");
        assert_eq!(
            single[field]["nats_sequence"],
            json!(sequence),
            "S112 {field}"
        );
        assert!(single[field]["status"].is_null(), "S112 {field}");
    }
    assert_eq!(single["start_t3_no_hdr"]["payload"], json!("three"));
    assert_eq!(single["start_t3_no_hdr"]["has_headers"], json!(false));
    assert!(single["start_t3_no_hdr"]["nats_sequence"].is_null());
    assert_eq!(single["start_future"]["status"], json!("404"));
    assert_eq!(
        single["start_future"]["description"],
        json!("Message Not Found")
    );
    assert_eq!(single["start_invalid"]["status"], json!("408"));
    assert_eq!(
        single["start_invalid"]["description"],
        json!("Malformed Request")
    );

    let batch = &event["batch"];
    let frames = |field: &str| batch[field].as_array().expect("S112 batch frames");
    let batch_from_t1 = frames("batch_from_t1");
    assert_eq!(batch_from_t1.len(), 3);
    assert_eq!(batch_from_t1[0]["payload"], json!("one"));
    assert_eq!(batch_from_t1[1]["payload"], json!("two"));
    assert_eq!(batch_from_t1[2]["status"], json!("204"));
    assert_eq!(batch_from_t1[2]["nats_num_pending"], json!("3"));
    assert_eq!(batch_from_t1[2]["nats_last_sequence"], json!("2"));
    let batch_from_t4 = frames("batch_from_t4");
    assert_eq!(batch_from_t4.len(), 3);
    assert_eq!(batch_from_t4[0]["payload"], json!("four"));
    assert_eq!(batch_from_t4[1]["payload"], json!("five"));
    assert_eq!(batch_from_t4[2]["nats_num_pending"], json!("0"));
    assert_eq!(batch_from_t4[2]["nats_last_sequence"], json!("5"));
    let batch_from_t5 = frames("batch_from_t5");
    assert_eq!(batch_from_t5.len(), 2);
    assert_eq!(batch_from_t5[0]["payload"], json!("five"));
    assert_eq!(batch_from_t5[0]["nats_num_pending"], json!("0"));
    assert_eq!(batch_from_t5[1]["nats_num_pending"], json!("0"));
    assert_eq!(batch_from_t5[1]["nats_last_sequence"], json!("5"));
    let batch_no_hdr = frames("batch_from_t3_no_hdr");
    assert_eq!(batch_no_hdr.len(), 3);
    assert_eq!(batch_no_hdr[0]["payload"], json!("three"));
    assert_eq!(batch_no_hdr[1]["payload"], json!("four"));
    assert_eq!(batch_no_hdr[0]["has_headers"], json!(false));
    assert_eq!(batch_no_hdr[1]["has_headers"], json!(false));
    assert_eq!(batch_no_hdr[2]["status"], json!("204"));
    assert_eq!(batch_no_hdr[2]["nats_num_pending"], json!("3"));
    assert_eq!(batch_no_hdr[2]["nats_last_sequence"], json!("4"));
    assert_eq!(frames("batch_future").len(), 1);
    assert_eq!(frames("batch_future")[0]["status"], json!("404"));

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S112");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s112_direct_get_start_time_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate direct get start_time differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S112 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s113_direct_get_multi_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s113-direct-multi")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S113 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    for (name, subject) in [("S113", "s113.>"), ("S113B", "s113b.>")] {
        jetstream
            .create_stream(async_nats::jetstream::stream::Config {
                name: name.to_owned(),
                subjects: vec![subject.to_owned()],
                allow_direct: true,
                storage: async_nats::jetstream::stream::StorageType::Memory,
                ..Default::default()
            })
            .await
            .expect("official async-nats S113 create stream");
    }
    for (subject, payload) in [
        ("s113.a", "a1"),
        ("s113.b", "b1"),
        ("s113.a", "a2"),
        ("s113.c", "c1"),
        ("s113.b", "b2"),
        ("s113.c", "c2"),
        ("s113.d.one", "d1"),
        ("s113.d.two", "d2"),
    ] {
        jetstream
            .publish(
                subject.to_owned(),
                Bytes::copy_from_slice(payload.as_bytes()),
            )
            .await
            .expect("official async-nats S113 publish")
            .await
            .expect("official async-nats S113 publish ack");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    client
        .flush()
        .await
        .expect("official async-nats S113 flush");
    let t5 = s112_message_time(&client, "S113", 5).await;
    for index in 0..1025 {
        client
            .publish(format!("s113b.s{index}"), Bytes::from_static(b"x"))
            .await
            .expect("official async-nats S113B publish");
    }
    client
        .flush()
        .await
        .expect("official async-nats S113B flush");

    let subject = "$JS.API.DIRECT.GET.S113";
    let cases = [
        ("all", r#"{"multi_last":["s113.>"]}"#.to_owned()),
        ("star", r#"{"multi_last":["s113.*"]}"#.to_owned()),
        (
            "explicit_dup",
            r#"{"multi_last":["s113.a","s113.>"]}"#.to_owned(),
        ),
        ("min_seq", r#"{"multi_last":["s113.>"],"seq":6}"#.to_owned()),
        (
            "min_seq_skip_all",
            r#"{"multi_last":["s113.a"],"seq":99}"#.to_owned(),
        ),
        (
            "batch_one",
            r#"{"multi_last":["s113.>"],"batch":1}"#.to_owned(),
        ),
        (
            "batch_two",
            r#"{"multi_last":["s113.>"],"batch":2}"#.to_owned(),
        ),
        (
            "max_bytes_one",
            r#"{"multi_last":["s113.>"],"max_bytes":8}"#.to_owned(),
        ),
        (
            "no_hdr_ignored",
            r#"{"multi_last":["s113.>"],"no_hdr":true}"#.to_owned(),
        ),
        (
            "start_time_ignored",
            json!({"multi_last": ["s113.a"], "start_time": t5}).to_string(),
        ),
        (
            "up_to_seq_a",
            r#"{"multi_last":["s113.a"],"up_to_seq":2}"#.to_owned(),
        ),
        (
            "up_to_seq_all",
            r#"{"multi_last":["s113.>"],"up_to_seq":4}"#.to_owned(),
        ),
        (
            "up_to_time",
            json!({"multi_last": ["s113.>"], "up_to_time": t5}).to_string(),
        ),
        (
            "up_to_time_before",
            r#"{"multi_last":["s113.>"],"up_to_time":"2000-01-01T00:00:00Z"}"#.to_owned(),
        ),
        ("no_results", r#"{"multi_last":["s113.none"]}"#.to_owned()),
    ];
    let mut outcomes = serde_json::Map::new();
    for (name, payload) in cases {
        outcomes.insert(
            name.to_owned(),
            Value::Array(s111_direct_get_frames(&client, subject, &payload).await),
        );
    }
    outcomes.insert(
        "too_many_results".to_owned(),
        Value::Array(
            s111_direct_get_frames(
                &client,
                "$JS.API.DIRECT.GET.S113B",
                r#"{"multi_last":["s113b.>"]}"#,
            )
            .await,
        ),
    );
    vec![Value::Object(outcomes)]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_get_multi_last_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-direct-multi-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S113 direct multi server");
    let candidate_events = s113_direct_get_multi_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    let frames = |field: &str| event[field].as_array().expect("S113 frames");
    let payloads = |field: &str| {
        frames(field)
            .iter()
            .filter(|frame| frame["status"].is_null())
            .map(|frame| frame["payload"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(payloads("all"), vec!["a2", "b2", "c2", "d1", "d2"]);
    assert_eq!(frames("all").len(), 6);
    assert_eq!(frames("all")[0]["nats_sequence"], json!("3"));
    assert_eq!(frames("all")[0]["nats_num_pending"], json!("4"));
    assert_eq!(frames("all")[0]["nats_last_sequence"], json!("0"));
    assert_eq!(frames("all")[4]["nats_sequence"], json!("8"));
    assert_eq!(frames("all")[5]["status"], json!("204"));
    assert_eq!(frames("all")[5]["nats_num_pending"], json!("0"));
    assert_eq!(frames("all")[5]["nats_last_sequence"], json!("8"));
    assert_eq!(frames("all")[5]["nats_up_to_sequence"], json!("8"));

    assert_eq!(payloads("star"), vec!["a2", "b2", "c2"]);
    assert_eq!(frames("star").len(), 4);
    assert_eq!(frames("star")[3]["nats_last_sequence"], json!("6"));
    assert_eq!(frames("star")[3]["nats_up_to_sequence"], json!("8"));
    assert_eq!(payloads("explicit_dup"), payloads("all"));
    assert_eq!(frames("explicit_dup").len(), 6);

    assert_eq!(payloads("min_seq"), vec!["c2", "d1", "d2"]);
    assert_eq!(frames("min_seq").len(), 4);
    assert_eq!(frames("min_seq")[0]["nats_sequence"], json!("6"));
    assert_eq!(frames("min_seq")[0]["nats_num_pending"], json!("2"));
    assert_eq!(frames("min_seq")[3]["nats_num_pending"], json!("0"));
    assert_eq!(frames("min_seq")[3]["nats_last_sequence"], json!("8"));

    assert_eq!(frames("min_seq_skip_all").len(), 1);
    assert_eq!(frames("min_seq_skip_all")[0]["status"], json!("204"));
    assert_eq!(
        frames("min_seq_skip_all")[0]["nats_num_pending"],
        json!("0")
    );
    assert_eq!(
        frames("min_seq_skip_all")[0]["nats_last_sequence"],
        json!("0")
    );
    assert_eq!(
        frames("min_seq_skip_all")[0]["nats_up_to_sequence"],
        json!("8")
    );

    assert_eq!(payloads("batch_one"), vec!["a2"]);
    assert_eq!(frames("batch_one").len(), 2);
    assert_eq!(frames("batch_one")[1]["nats_num_pending"], json!("4"));
    assert_eq!(frames("batch_one")[1]["nats_last_sequence"], json!("3"));
    assert_eq!(payloads("batch_two"), vec!["a2", "b2"]);
    assert_eq!(frames("batch_two").len(), 3);
    assert_eq!(frames("batch_two")[2]["nats_num_pending"], json!("3"));
    assert_eq!(frames("batch_two")[2]["nats_last_sequence"], json!("5"));

    assert_eq!(payloads("max_bytes_one"), vec!["a2"]);
    assert_eq!(frames("max_bytes_one").len(), 2);
    assert_eq!(frames("max_bytes_one")[1]["nats_num_pending"], json!("4"));
    assert_eq!(frames("max_bytes_one")[1]["nats_last_sequence"], json!("3"));

    assert_eq!(payloads("no_hdr_ignored"), payloads("all"));
    assert!(
        frames("no_hdr_ignored")[..5]
            .iter()
            .all(|frame| frame["has_headers"] == json!(true))
    );
    assert_eq!(payloads("start_time_ignored"), vec!["a2"]);
    assert_eq!(frames("start_time_ignored").len(), 2);
    assert_eq!(frames("start_time_ignored")[0]["nats_sequence"], json!("3"));

    assert_eq!(payloads("up_to_seq_a"), vec!["a1"]);
    assert_eq!(frames("up_to_seq_a").len(), 2);
    assert_eq!(frames("up_to_seq_a")[1]["nats_up_to_sequence"], json!("2"));
    assert_eq!(payloads("up_to_seq_all"), vec!["b1", "a2", "c1"]);
    assert_eq!(frames("up_to_seq_all").len(), 4);
    assert_eq!(
        frames("up_to_seq_all")[3]["nats_up_to_sequence"],
        json!("4")
    );
    assert_eq!(frames("up_to_seq_all")[3]["nats_last_sequence"], json!("4"));
    assert_eq!(payloads("up_to_time"), vec!["b1", "a2", "c1"]);
    assert_eq!(frames("up_to_time").len(), 4);
    assert_eq!(frames("up_to_time")[3]["nats_up_to_sequence"], json!("4"));
    for field in ["up_to_time_before", "no_results"] {
        assert_eq!(frames(field).len(), 1, "S113 {field}");
        assert_eq!(frames(field)[0]["status"], json!("404"), "S113 {field}");
        assert_eq!(
            frames(field)[0]["description"],
            json!("No Results"),
            "S113 {field}"
        );
    }
    assert_eq!(frames("too_many_results").len(), 1);
    assert_eq!(frames("too_many_results")[0]["status"], json!("413"));
    assert_eq!(
        frames("too_many_results")[0]["description"],
        json!("Too Many Results")
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S113");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s113_direct_get_multi_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate direct get multi_last differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S113 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s114_consumer_pause_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s114-consumer-pause")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S114 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S114".to_owned(),
            subjects: vec!["s114.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S114 create stream");
    stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .expect("official async-nats S114 create consumer");

    let future = r#"{"pause_until":"2099-01-01T00:00:00Z"}"#;
    let past = r#"{"pause_until":"2000-01-01T00:00:00Z"}"#;
    let mut outcomes = serde_json::Map::new();
    outcomes.insert(
        "pause_future".to_owned(),
        s114_pause_outcome(&client, "S114", "C1", future).await,
    );
    outcomes.insert(
        "info_paused".to_owned(),
        s114_consumer_info_outcome(&client, "S114", "C1").await,
    );
    outcomes.insert(
        "pause_past".to_owned(),
        s114_pause_outcome(&client, "S114", "C1", past).await,
    );
    outcomes.insert(
        "info_past".to_owned(),
        s114_consumer_info_outcome(&client, "S114", "C1").await,
    );
    outcomes.insert(
        "pause_future_again".to_owned(),
        s114_pause_outcome(&client, "S114", "C1", future).await,
    );
    outcomes.insert(
        "resume_empty".to_owned(),
        s114_pause_outcome(&client, "S114", "C1", "").await,
    );
    outcomes.insert(
        "info_resumed_empty".to_owned(),
        s114_consumer_info_outcome(&client, "S114", "C1").await,
    );
    outcomes.insert(
        "pause_future_again2".to_owned(),
        s114_pause_outcome(&client, "S114", "C1", future).await,
    );
    outcomes.insert(
        "resume_empty_object".to_owned(),
        s114_pause_outcome(&client, "S114", "C1", "{}").await,
    );
    outcomes.insert(
        "info_resumed_object".to_owned(),
        s114_consumer_info_outcome(&client, "S114", "C1").await,
    );
    outcomes.insert(
        "pause_future_again3".to_owned(),
        s114_pause_outcome(&client, "S114", "C1", future).await,
    );
    outcomes.insert(
        "resume_zero".to_owned(),
        s114_pause_outcome(
            &client,
            "S114",
            "C1",
            r#"{"pause_until":"0001-01-01T00:00:00Z"}"#,
        )
        .await,
    );
    outcomes.insert(
        "info_resumed_zero".to_owned(),
        s114_consumer_info_outcome(&client, "S114", "C1").await,
    );
    outcomes.insert(
        "pause_future_again4".to_owned(),
        s114_pause_outcome(&client, "S114", "C1", future).await,
    );
    outcomes.insert(
        "unknown_field".to_owned(),
        s114_pause_outcome(
            &client,
            "S114",
            "C1",
            r#"{"pause_until":"2099-01-01T00:00:00Z","unknown":true}"#,
        )
        .await,
    );
    outcomes.insert(
        "info_after_unknown".to_owned(),
        s114_consumer_info_outcome(&client, "S114", "C1").await,
    );
    outcomes.insert(
        "wrong_type".to_owned(),
        s114_pause_outcome(&client, "S114", "C1", r#"{"pause_until":1}"#).await,
    );
    outcomes.insert(
        "array".to_owned(),
        s114_pause_outcome(&client, "S114", "C1", "[]").await,
    );
    outcomes.insert(
        "truncated".to_owned(),
        s114_pause_outcome(&client, "S114", "C1", "{").await,
    );
    outcomes.insert(
        "info_after_errors".to_owned(),
        s114_consumer_info_outcome(&client, "S114", "C1").await,
    );
    outcomes.insert(
        "resume_non_json".to_owned(),
        s114_pause_outcome(&client, "S114", "C1", "not-json").await,
    );
    outcomes.insert(
        "info_after_non_json".to_owned(),
        s114_consumer_info_outcome(&client, "S114", "C1").await,
    );
    outcomes.insert(
        "missing_stream".to_owned(),
        s114_pause_outcome(&client, "S114MISSING", "C1", "{}").await,
    );
    outcomes.insert(
        "missing_consumer".to_owned(),
        s114_pause_outcome(&client, "S114", "NOPE", "{}").await,
    );
    outcomes.insert(
        "missing_invalid_json".to_owned(),
        s114_pause_outcome(&client, "S114MISSING", "C1", "{").await,
    );
    vec![Value::Object(outcomes)]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_pause_request_and_info_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-consumer-pause-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S114 consumer pause server");
    let candidate_events = s114_consumer_pause_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    assert_eq!(event["pause_future"]["paused"], json!(true));
    assert_eq!(
        event["pause_future"]["pause_until"],
        json!("2099-01-01T00:00:00Z")
    );
    assert_eq!(
        event["pause_future"]["pause_remaining_present"],
        json!(true)
    );
    assert_eq!(
        event["info_paused"]["type"],
        json!("io.nats.jetstream.api.v1.consumer_info_response")
    );
    assert_eq!(event["info_paused"]["name"], json!("C1"));
    assert_eq!(event["info_paused"]["stream_name"], json!("S114"));
    assert_eq!(
        event["info_paused"]["config_pause_until"],
        json!("2099-01-01T00:00:00Z")
    );
    assert_eq!(event["info_paused"]["paused"], json!(true));
    assert_eq!(event["info_paused"]["paused_present"], json!(true));
    assert_eq!(event["info_paused"]["pause_remaining_present"], json!(true));

    assert_eq!(event["pause_past"]["paused"], json!(false));
    assert_eq!(
        event["pause_past"]["pause_until"],
        json!("2000-01-01T00:00:00Z")
    );
    assert_eq!(event["pause_past"]["pause_remaining_present"], json!(false));
    assert_eq!(
        event["info_past"]["config_pause_until"],
        json!("2000-01-01T00:00:00Z")
    );
    assert_eq!(event["info_past"]["paused_present"], json!(false));
    assert_eq!(event["info_past"]["pause_remaining_present"], json!(false));
    for (resume, info) in [
        ("resume_empty", "info_resumed_empty"),
        ("resume_empty_object", "info_resumed_object"),
        ("resume_zero", "info_resumed_zero"),
        ("resume_non_json", "info_after_non_json"),
    ] {
        assert_eq!(event[resume]["paused"], json!(false), "S114 {resume}");
        assert_eq!(
            event[resume]["pause_until"],
            json!("0001-01-01T00:00:00Z"),
            "S114 {resume}"
        );
        assert_eq!(
            event[resume]["pause_remaining_present"],
            json!(false),
            "S114 {resume}"
        );
        assert!(event[info]["config_pause_until"].is_null(), "S114 {info}");
        assert_eq!(event[info]["paused_present"], json!(false), "S114 {info}");
        assert_eq!(
            event[info]["pause_remaining_present"],
            json!(false),
            "S114 {info}"
        );
    }
    for info in ["info_after_unknown", "info_after_errors"] {
        assert_eq!(
            event[info]["config_pause_until"],
            json!("2099-01-01T00:00:00Z"),
            "S114 {info}"
        );
        assert_eq!(event[info]["paused"], json!(true), "S114 {info}");
    }
    for (field, description) in [
        (
            "unknown_field",
            "invalid JSON: json: unknown field \"unknown\"",
        ),
        (
            "wrong_type",
            "invalid JSON: json: cannot unmarshal number into Go struct field JSApiConsumerPauseRequest.pause_until of type time.Time",
        ),
        (
            "array",
            "invalid JSON: json: cannot unmarshal array into Go value of type server.JSApiConsumerPauseRequest",
        ),
        ("truncated", "invalid JSON: unexpected EOF"),
        ("missing_invalid_json", "invalid JSON: unexpected EOF"),
    ] {
        assert_eq!(
            event[field]["type"],
            json!("io.nats.jetstream.api.v1.consumer_pause_response"),
            "S114 {field}"
        );
        assert_eq!(event[field]["error"]["code"], json!(400), "S114 {field}");
        assert_eq!(
            event[field]["error"]["err_code"],
            json!(10025),
            "S114 {field}"
        );
        assert_eq!(
            event[field]["error"]["description"],
            json!(description),
            "S114 {field}"
        );
        assert_eq!(event[field]["paused"], json!(false), "S114 {field}");
        assert_eq!(
            event[field]["pause_until"],
            json!("0001-01-01T00:00:00Z"),
            "S114 {field}"
        );
    }
    assert_eq!(
        event["missing_stream"]["error"],
        json!({"code": 404, "err_code": 10059, "description": "stream not found"})
    );
    assert_eq!(
        event["missing_consumer"]["error"],
        json!({"code": 404, "err_code": 10014, "description": "consumer not found"})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S114");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s114_consumer_pause_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate consumer pause differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S114 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

fn s115_message_summary(message: &async_nats::Message) -> Value {
    json!({
        "subject": message.subject.as_str(),
        "payload": String::from_utf8_lossy(&message.payload),
        "has_reply": message.reply.is_some(),
        "status": message.status.as_ref().map(|status| status.to_string()),
    })
}

async fn s115_pause_delivery_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s115-pause-delivery")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S115 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S115".to_owned(),
            subjects: vec!["s115.in.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S115 create stream");
    let mut push_sub = client
        .subscribe("s115.deliver")
        .await
        .expect("official async-nats S115 push subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S115 flush");
    stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("P1".to_owned()),
            deliver_subject: "s115.deliver".to_owned(),
            filter_subject: "s115.in.push".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .expect("official async-nats S115 create push consumer");
    stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "s115.in.pull".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .expect("official async-nats S115 create pull consumer");

    let pause_until = (time::OffsetDateTime::now_utc() + time::Duration::milliseconds(1200))
        .format(&time::format_description::well_known::Rfc3339)
        .expect("S115 pause_until format");
    let pause_payload = json!({"pause_until": pause_until}).to_string();
    let push_pause = s114_pause_outcome(&client, "S115", "P1", &pause_payload).await;
    let pull_pause = s114_pause_outcome(&client, "S115", "C1", &pause_payload).await;

    client
        .publish("s115.in.push", Bytes::from_static(b"push-one"))
        .await
        .expect("official async-nats S115 publish push");
    client
        .publish("s115.in.pull", Bytes::from_static(b"pull-one"))
        .await
        .expect("official async-nats S115 publish pull");
    client
        .flush()
        .await
        .expect("official async-nats S115 flush");

    let inbox = client.new_inbox();
    let mut pull_sub = client
        .subscribe(inbox.clone())
        .await
        .expect("official async-nats S115 pull reply subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S115 flush");
    client
        .publish_with_reply(
            "$JS.API.CONSUMER.MSG.NEXT.S115.C1",
            inbox,
            Bytes::from_static(br#"{"batch":1,"expires":3000000000}"#),
        )
        .await
        .expect("official async-nats S115 pull request");
    client
        .flush()
        .await
        .expect("official async-nats S115 flush");

    let push_early = tokio::time::timeout(Duration::from_millis(150), push_sub.next())
        .await
        .is_ok_and(|message| message.is_some());
    let pull_early = tokio::time::timeout(Duration::from_millis(150), pull_sub.next())
        .await
        .is_ok_and(|message| message.is_some());
    let push_later = if push_early {
        Value::Null
    } else {
        tokio::time::timeout(Duration::from_secs(4), push_sub.next())
            .await
            .ok()
            .flatten()
            .map(|message| s115_message_summary(&message))
            .unwrap_or(Value::Null)
    };
    let pull_later = if pull_early {
        Value::Null
    } else {
        tokio::time::timeout(Duration::from_secs(4), pull_sub.next())
            .await
            .ok()
            .flatten()
            .map(|message| s115_message_summary(&message))
            .unwrap_or(Value::Null)
    };
    vec![json!({
        "push_paused": push_pause["paused"],
        "pull_paused": pull_pause["paused"],
        "push_early_received": push_early,
        "pull_early_received": pull_early,
        "push_later": push_later,
        "pull_later": pull_later,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-pause-delivery-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S115 pause delivery server");
    let candidate_events = s115_pause_delivery_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    assert_eq!(event["push_paused"], json!(true));
    assert_eq!(event["pull_paused"], json!(true));
    assert_eq!(event["push_early_received"], json!(false));
    assert_eq!(event["pull_early_received"], json!(false));
    assert_eq!(event["push_later"]["subject"], json!("s115.in.push"));
    assert_eq!(event["push_later"]["payload"], json!("push-one"));
    assert_eq!(event["push_later"]["has_reply"], json!(true));
    assert_eq!(event["pull_later"]["subject"], json!("s115.in.pull"));
    assert_eq!(event["pull_later"]["payload"], json!("pull-one"));
    assert_eq!(event["pull_later"]["has_reply"], json!(true));

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S115");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s115_pause_delivery_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate paused delivery suppression/resume differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S115 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s116_domain_response(client: &async_nats::Client, subject: &str, payload: &str) -> Value {
    let response = client
        .request(
            subject.to_owned(),
            Bytes::copy_from_slice(payload.as_bytes()),
        )
        .await
        .expect("official async-nats S116 domain API request");
    serde_json::from_slice(&response.payload).expect("official async-nats S116 domain API JSON")
}

async fn s116_domain_api_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s116-domain-api")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S116 client connects");
    let domain_js = async_nats::jetstream::with_domain(client.clone(), "s116-domain");
    let mut stream = domain_js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S116".to_owned(),
            subjects: vec!["s116.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S116 typed domain create stream");
    let typed_name = stream
        .info()
        .await
        .expect("official async-nats S116 typed domain stream info")
        .config
        .name
        .clone();

    let create = s116_domain_response(
        &client,
        "$JS.s116-domain.API.STREAM.CREATE.S116B",
        r#"{"name":"S116B","subjects":["s116b.>"],"storage":"memory"}"#,
    )
    .await;
    let info = s116_domain_response(&client, "$JS.s116-domain.API.STREAM.INFO.S116", "").await;
    let mut config = stream
        .info()
        .await
        .expect("official async-nats S116 stream info before update")
        .config
        .clone();
    config.max_messages = 10;
    let update_payload = serde_json::to_string(&config).expect("S116 update config JSON");
    let update = s116_domain_response(
        &client,
        "$JS.s116-domain.API.STREAM.UPDATE.S116",
        &update_payload,
    )
    .await;
    let list = s116_domain_response(&client, "$JS.s116-domain.API.STREAM.LIST", "{}").await;

    let names = list["streams"]
        .as_array()
        .map(|streams| {
            streams
                .iter()
                .map(|stream| stream["config"]["name"].clone())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let domains = list["streams"]
        .as_array()
        .map(|streams| {
            streams
                .iter()
                .map(|stream| stream["domain"].clone())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    vec![json!({
        "typed_name": typed_name,
        "create": {
            "type": create["type"],
            "did_create": create["did_create"],
            "name": create["config"]["name"],
            "domain_present": create.get("domain").is_some(),
        },
        "info": {
            "type": info["type"],
            "name": info["config"]["name"],
            "domain": info["domain"],
            "domain_present": info.get("domain").is_some(),
            "messages": info["state"]["messages"],
        },
        "update": {
            "type": update["type"],
            "name": update["config"]["name"],
            "domain": update["domain"],
            "domain_present": update.get("domain").is_some(),
            "max_msgs": update["config"]["max_msgs"],
        },
        "list": {
            "type": list["type"],
            "total": list["total"],
            "names": names,
            "domains": domains,
        },
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn domain_api_routing_and_stream_info_domain_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-domain-api-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n  domain: \"s116-domain\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S116 domain API server");
    let candidate_events = s116_domain_api_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    assert_eq!(event["typed_name"], json!("S116"));
    assert_eq!(
        event["create"]["type"],
        json!("io.nats.jetstream.api.v1.stream_create_response")
    );
    assert_eq!(event["create"]["did_create"], json!(true));
    assert_eq!(event["create"]["domain_present"], json!(false));
    assert_eq!(
        event["info"]["type"],
        json!("io.nats.jetstream.api.v1.stream_info_response")
    );
    assert_eq!(event["info"]["domain"], json!("s116-domain"));
    assert_eq!(event["info"]["domain_present"], json!(true));
    assert_eq!(
        event["update"]["type"],
        json!("io.nats.jetstream.api.v1.stream_update_response")
    );
    assert_eq!(event["update"]["domain"], json!("s116-domain"));
    assert_eq!(event["update"]["domain_present"], json!(true));
    assert_eq!(event["update"]["max_msgs"], json!(10));
    assert_eq!(
        event["list"]["type"],
        json!("io.nats.jetstream.api.v1.stream_list_response")
    );
    assert_eq!(event["list"]["total"], json!(2));
    assert_eq!(event["list"]["names"], json!(["S116", "S116B"]));
    assert_eq!(
        event["list"]["domains"],
        json!(["s116-domain", "s116-domain"])
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S116");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s116_domain_api_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate domain API/StreamInfo domain differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S116 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s117_account_info_outcome(client: &async_nats::Client, subject: &str) -> Value {
    let response = client
        .request(subject.to_owned(), Bytes::new())
        .await
        .expect("official async-nats S117 account info request");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S117 account info JSON");
    json!({
        "type": value["type"],
        "domain": value["domain"],
        "domain_present": value.get("domain").is_some(),
        "streams": value["streams"],
        "consumers": value["consumers"],
        "api_total": value["api"]["total"],
    })
}

async fn s117_domain_account_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s117-domain-account")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S117 client connects");
    let default_js = async_nats::jetstream::new(client.clone());
    default_js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S117".to_owned(),
            subjects: vec!["s117.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S117 default API create stream");
    let default_account = default_js
        .query_account()
        .await
        .expect("official async-nats S117 default typed account");
    let domain_js = async_nats::jetstream::with_domain(client.clone(), "s117-domain");
    let domain_account = domain_js
        .query_account()
        .await
        .expect("official async-nats S117 domain typed account");
    let raw_default = s117_account_info_outcome(&client, "$JS.API.INFO").await;
    let raw_domain = s117_account_info_outcome(&client, "$JS.s117-domain.API.INFO").await;
    vec![json!({
        "default_typed": {
            "domain": default_account.domain,
            "streams": default_account.streams,
            "consumers": default_account.consumers,
        },
        "domain_typed": {
            "domain": domain_account.domain,
            "streams": domain_account.streams,
            "consumers": domain_account.consumers,
        },
        "raw_default": raw_default,
        "raw_domain": raw_domain,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn domain_account_info_and_default_api_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-domain-account-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n  domain: \"s117-domain\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S117 domain account server");
    let candidate_events = s117_domain_account_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    let event = &candidate_events[0];
    assert_eq!(event["default_typed"]["domain"], json!("s117-domain"));
    assert_eq!(event["domain_typed"]["domain"], json!("s117-domain"));
    assert_eq!(event["default_typed"]["streams"], json!(1));
    assert_eq!(event["domain_typed"]["streams"], json!(1));
    for field in ["raw_default", "raw_domain"] {
        assert_eq!(
            event[field]["type"],
            json!("io.nats.jetstream.api.v1.account_info_response"),
            "S117 {field}"
        );
        assert_eq!(event[field]["domain"], json!("s117-domain"), "S117 {field}");
        assert_eq!(event[field]["domain_present"], json!(true), "S117 {field}");
        assert_eq!(event[field]["streams"], json!(1), "S117 {field}");
    }

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S117");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s117_domain_account_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate domain account info/default API differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S117 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

fn s118_ack_reply_summary(reply: &str) -> Value {
    let tokens: Vec<&str> = reply.split('.').collect();
    let format = match tokens.len() {
        9 => "v1",
        11 => "v2",
        _ => "other",
    };
    let timestamp_index = match tokens.len() {
        9 => 7,
        11 => 9,
        _ => usize::MAX,
    };
    let timestamp_numeric = tokens
        .get(timestamp_index)
        .is_some_and(|token| token.parse::<u64>().is_ok());
    let normalized: Vec<String> = tokens
        .iter()
        .enumerate()
        .map(|(index, token)| {
            if index == timestamp_index {
                "<ts>".to_owned()
            } else {
                (*token).to_owned()
            }
        })
        .collect();
    json!({
        "format": format,
        "tokens": normalized,
        "timestamp_numeric": timestamp_numeric,
    })
}

async fn s118_receive_ack_reply(subscriber: &mut async_nats::Subscriber) -> async_nats::Subject {
    let message = tokio::time::timeout(Duration::from_secs(2), subscriber.next())
        .await
        .expect("official async-nats S118 delivery timed out")
        .expect("official async-nats S118 subscriber ended");
    message.reply.expect("official async-nats S118 ACK reply")
}

async fn s118_consumer_info(client: &async_nats::Client, stream: &str, consumer: &str) -> Value {
    let response = client
        .request(
            format!("$JS.API.CONSUMER.INFO.{stream}.{consumer}"),
            Bytes::new(),
        )
        .await
        .expect("official async-nats S118 consumer info");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S118 consumer info JSON");
    json!({
        "type": value["type"],
        "delivered_stream_seq": value["delivered"]["stream_seq"],
        "delivered_consumer_seq": value["delivered"]["consumer_seq"],
        "ack_floor_stream_seq": value["ack_floor"]["stream_seq"],
        "ack_floor_consumer_seq": value["ack_floor"]["consumer_seq"],
        "num_ack_pending": value["num_ack_pending"],
        "num_pending": value["num_pending"],
    })
}

async fn s118_wait_ack_floor(client: &async_nats::Client, stream: &str, consumer: &str) -> Value {
    let mut info = s118_consumer_info(client, stream, consumer).await;
    for _ in 0..80 {
        if info["ack_floor_stream_seq"] == json!(1) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        info = s118_consumer_info(client, stream, consumer).await;
    }
    info
}

async fn s118_wait_stream_empty(client: &async_nats::Client, stream: &str) -> Value {
    let mut summary = Value::Null;
    for _ in 0..80 {
        let response = client
            .request(format!("$JS.API.STREAM.INFO.{stream}"), Bytes::new())
            .await
            .expect("official async-nats S118 stream info");
        let value: Value = serde_json::from_slice(&response.payload)
            .expect("official async-nats S118 stream info JSON");
        summary = json!({
            "type": value["type"],
            "messages": value["state"]["messages"],
            "first_seq": value["state"]["first_seq"],
            "last_seq": value["state"]["last_seq"],
        });
        if summary["messages"] == json!(0) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    summary
}

async fn s118_ack_subject_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s118-ack-subject")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S118 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S118".to_owned(),
            subjects: vec!["s118.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S118 create stream");
    let mut push_sub = client
        .subscribe("s118deliver")
        .await
        .expect("official async-nats S118 push subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S118 flush");
    stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("C1".to_owned()),
            deliver_subject: "s118deliver".to_owned(),
            filter_subject: "s118.in".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .expect("official async-nats S118 create push consumer");
    client
        .publish("s118.in", Bytes::from_static(b"ack-v2"))
        .await
        .expect("official async-nats S118 publish");
    client
        .flush()
        .await
        .expect("official async-nats S118 publish flush");
    let reply = s118_receive_ack_reply(&mut push_sub).await;
    let reply_summary = s118_ack_reply_summary(reply.as_str());
    client
        .publish(reply, Bytes::new())
        .await
        .expect("official async-nats S118 ACK publish");
    client
        .flush()
        .await
        .expect("official async-nats S118 ACK flush");
    let info = s118_wait_ack_floor(&client, "S118", "C1").await;
    let mut events = vec![json!({
        "case": "limits",
        "reply": reply_summary,
        "info": info,
    })];

    let workqueue = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S118WQ".to_owned(),
            subjects: vec!["w118.>".to_owned()],
            retention: async_nats::jetstream::stream::RetentionPolicy::WorkQueue,
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S118 create workqueue stream");
    let mut workqueue_sub = client
        .subscribe("s118wqdeliver")
        .await
        .expect("official async-nats S118 workqueue subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S118 workqueue flush");
    workqueue
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("W1".to_owned()),
            deliver_subject: "s118wqdeliver".to_owned(),
            filter_subject: "w118.in".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .expect("official async-nats S118 create workqueue consumer");
    client
        .publish("w118.in", Bytes::from_static(b"ack-v2-workqueue"))
        .await
        .expect("official async-nats S118 workqueue publish");
    client
        .flush()
        .await
        .expect("official async-nats S118 workqueue publish flush");
    let workqueue_reply = s118_receive_ack_reply(&mut workqueue_sub).await;
    let workqueue_reply_summary = s118_ack_reply_summary(workqueue_reply.as_str());
    client
        .publish(workqueue_reply, Bytes::new())
        .await
        .expect("official async-nats S118 workqueue ACK publish");
    client
        .flush()
        .await
        .expect("official async-nats S118 workqueue ACK flush");
    let workqueue_state = s118_wait_stream_empty(&client, "S118WQ").await;
    events.push(json!({
        "case": "workqueue",
        "reply": workqueue_reply_summary,
        "stream": workqueue_state,
    }));
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ack_v2_subject_and_ack_processing_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-ack-v2-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let cases = [
        (
            "v2-domain",
            "feature_flags {\n  js_ack_fc_v2: true\n}\njetstream {\n  store_dir: \"{store}\"\n  domain: \"s118-domain\"\n}\n",
        ),
        ("v1-default", "jetstream {\n  store_dir: \"{store}\"\n}\n"),
    ];

    let mut candidate_events = Vec::new();
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    for (case_name, case_config) in cases {
        let candidate_case_store = candidate_store.join(case_name);
        std::fs::create_dir_all(&candidate_case_store).unwrap();
        let candidate_store_text = candidate_case_store.to_string_lossy().replace('\\', "/");
        let candidate_tcp_port = free_port();
        let candidate_monitor_port = free_port();
        let candidate_config_path = root.join(format!("candidate-{case_name}.conf"));
        std::fs::write(
            &candidate_config_path,
            format!(
                "host: \"127.0.0.1\"\nport: {candidate_tcp_port}\nhttp_port: {candidate_monitor_port}\n{}",
                case_config.replace("{store}", &candidate_store_text)
            ),
        )
        .unwrap();
        let mut config = ServerConfig::default();
        config.load_config_file(&candidate_config_path).unwrap();
        let candidate = Server::start(config)
            .await
            .expect("start candidate S118 ACK subject server");
        let events = s118_ack_subject_scenario(
            candidate.addr().port(),
            candidate.monitor_addr().unwrap().port(),
        )
        .await;
        candidate.shutdown().await;

        if case_name == "v2-domain" {
            assert_eq!(events.len(), 2, "S118 v2 event count");
            assert_eq!(events[0]["reply"]["format"], json!("v2"));
            assert_eq!(
                events[0]["reply"]["tokens"],
                json!([
                    "$JS",
                    "ACK",
                    "s118-domain",
                    "szMpdrwD",
                    "S118",
                    "C1",
                    "1",
                    "1",
                    "1",
                    "<ts>",
                    "0"
                ])
            );
            assert_eq!(events[0]["reply"]["timestamp_numeric"], json!(true));
            assert_eq!(events[0]["info"]["ack_floor_stream_seq"], json!(1));
            assert_eq!(events[0]["info"]["ack_floor_consumer_seq"], json!(1));
            assert_eq!(events[0]["info"]["delivered_stream_seq"], json!(1));
            assert_eq!(events[0]["info"]["delivered_consumer_seq"], json!(1));
            assert_eq!(events[0]["info"]["num_ack_pending"], json!(0));
            assert_eq!(events[0]["info"]["num_pending"], json!(0));
            assert_eq!(events[1]["reply"]["format"], json!("v2"));
            assert_eq!(
                events[1]["reply"]["tokens"],
                json!([
                    "$JS",
                    "ACK",
                    "s118-domain",
                    "szMpdrwD",
                    "S118WQ",
                    "W1",
                    "1",
                    "1",
                    "1",
                    "<ts>",
                    "0"
                ])
            );
            assert_eq!(events[1]["stream"]["messages"], json!(0));
            assert_eq!(events[1]["stream"]["first_seq"], json!(2));
            assert_eq!(events[1]["stream"]["last_seq"], json!(1));
        } else {
            assert_eq!(events.len(), 2, "S118 v1 event count");
            assert_eq!(events[0]["reply"]["format"], json!("v1"));
            assert_eq!(
                events[0]["reply"]["tokens"],
                json!(["$JS", "ACK", "S118", "C1", "1", "1", "1", "<ts>", "0"])
            );
            assert_eq!(events[0]["reply"]["timestamp_numeric"], json!(true));
            assert_eq!(events[0]["info"]["ack_floor_stream_seq"], json!(1));
            assert_eq!(events[0]["info"]["ack_floor_consumer_seq"], json!(1));
            assert_eq!(events[0]["info"]["num_ack_pending"], json!(0));
            assert_eq!(events[0]["info"]["num_pending"], json!(0));
            assert_eq!(events[1]["reply"]["format"], json!("v1"));
            assert_eq!(
                events[1]["reply"]["tokens"],
                json!(["$JS", "ACK", "S118WQ", "W1", "1", "1", "1", "<ts>", "0"])
            );
            assert_eq!(events[1]["stream"]["messages"], json!(0));
            assert_eq!(events[1]["stream"]["first_seq"], json!(2));
            assert_eq!(events[1]["stream"]["last_seq"], json!(1));
        }
        candidate_events.extend(events);

        let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
        if let Some(reference) = reference.as_ref() {
            let reference_path = PathBuf::from(reference.as_os_str());
            assert!(
                reference_path.is_file(),
                "missing reference binary {reference_path:?}"
            );
            let reference_case_store = reference_store.join(case_name);
            std::fs::create_dir_all(&reference_case_store).unwrap();
            let reference_store_text = reference_case_store.to_string_lossy().replace('\\', "/");
            let reference_tcp_port = free_port();
            let reference_monitor_port = free_port();
            let reference_config_path = root.join(format!("reference-{case_name}.conf"));
            std::fs::write(
                &reference_config_path,
                format!(
                    "host: \"127.0.0.1\"\nport: {reference_tcp_port}\nhttp_port: {reference_monitor_port}\n{}",
                    case_config.replace("{store}", &reference_store_text)
                ),
            )
            .unwrap();
            let child = Command::new(&reference_path)
                .arg("-c")
                .arg(&reference_config_path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn reference nats-server for S118");
            let mut reference_server = ReferenceServer {
                child,
                directory: root.clone(),
            };
            wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
            wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
            let _ = s86_wait_zero_connections(reference_monitor_port).await;
            let events =
                s118_ack_subject_scenario(reference_tcp_port, reference_monitor_port).await;
            reference_events.extend(events);
            reference_servers.push(reference_server);
        }
    }
    if std::env::var_os("NATS_RS_REFERENCE_BIN").is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate ACK v2 subject/processing differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S118 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s119_consumer_info(client: &async_nats::Client, stream: &str, consumer: &str) -> Value {
    let response = client
        .request(
            format!("$JS.API.CONSUMER.INFO.{stream}.{consumer}"),
            Bytes::new(),
        )
        .await
        .expect("official async-nats S119 consumer info");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S119 consumer info JSON");
    json!({
        "type": value["type"],
        "name": value["name"],
        "delivered_stream_seq": value["delivered"]["stream_seq"],
        "delivered_consumer_seq": value["delivered"]["consumer_seq"],
        "ack_floor_stream_seq": value["ack_floor"]["stream_seq"],
        "ack_floor_consumer_seq": value["ack_floor"]["consumer_seq"],
        "num_pending": value["num_pending"],
        "num_ack_pending": value["num_ack_pending"],
        "num_waiting": value["num_waiting"],
    })
}

async fn s119_wait_ack_floor(
    client: &async_nats::Client,
    stream: &str,
    consumer: &str,
    expected: u64,
) -> Value {
    let mut info = s119_consumer_info(client, stream, consumer).await;
    for _ in 0..80 {
        if info["ack_floor_stream_seq"] == json!(expected) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        info = s119_consumer_info(client, stream, consumer).await;
    }
    info
}

async fn s119_pull_one(client: &async_nats::Client, stream: &str, consumer: &str) -> Value {
    let inbox = client.new_inbox();
    let mut reply_sub = client
        .subscribe(inbox.clone())
        .await
        .expect("official async-nats S119 pull reply subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S119 pull flush");
    client
        .publish_with_reply(
            format!("$JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer}"),
            inbox,
            Bytes::from_static(br#"{"batch":1,"expires":3000000000}"#),
        )
        .await
        .expect("official async-nats S119 pull request");
    client
        .flush()
        .await
        .expect("official async-nats S119 pull request flush");
    let message = tokio::time::timeout(Duration::from_secs(3), reply_sub.next())
        .await
        .expect("official async-nats S119 pull delivery timed out")
        .expect("official async-nats S119 pull subscriber ended");
    let reply = message
        .reply
        .expect("official async-nats S119 pull ACK reply");
    let tokens: Vec<&str> = reply.as_str().split('.').collect();
    let stream_seq = tokens.get(5).and_then(|token| token.parse::<u64>().ok());
    let payload = String::from_utf8_lossy(&message.payload).to_string();
    client
        .publish(reply, Bytes::new())
        .await
        .expect("official async-nats S119 pull ACK publish");
    client
        .flush()
        .await
        .expect("official async-nats S119 pull ACK flush");
    json!({"payload": payload, "stream_seq": stream_seq})
}

async fn s119_reset_raw(
    client: &async_nats::Client,
    stream: &str,
    consumer: &str,
    payload: &str,
) -> Value {
    let response = client
        .request(
            format!("$JS.API.CONSUMER.RESET.{stream}.{consumer}"),
            Bytes::copy_from_slice(payload.as_bytes()),
        )
        .await
        .expect("official async-nats S119 raw reset request");
    let value: Value =
        serde_json::from_slice(&response.payload).expect("official async-nats S119 reset JSON");
    json!({
        "type": value["type"],
        "error": value["error"],
        "error_present": value.get("error").is_some(),
        "reset_seq": value["reset_seq"],
        "delivered_stream_seq": value["delivered"]["stream_seq"],
        "delivered_consumer_seq": value["delivered"]["consumer_seq"],
        "ack_floor_stream_seq": value["ack_floor"]["stream_seq"],
        "ack_floor_consumer_seq": value["ack_floor"]["consumer_seq"],
        "num_pending": value["num_pending"],
        "num_ack_pending": value["num_ack_pending"],
    })
}

async fn s119_reset_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s119-consumer-reset")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S119 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S119".to_owned(),
            subjects: vec!["s119.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S119 create stream");
    for payload in [b"one".as_slice(), b"two".as_slice(), b"three".as_slice()] {
        jetstream
            .publish("s119.in", payload.to_vec().into())
            .await
            .expect("official async-nats S119 publish request")
            .await
            .expect("official async-nats S119 publish ack");
    }
    let mut c1 = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "s119.in".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .expect("official async-nats S119 create C1");
    let first_pull = s119_pull_one(&client, "S119", "C1").await;
    let info_after_first_ack = s119_wait_ack_floor(&client, "S119", "C1", 1).await;
    let reset_two = c1
        .reset(Some(2))
        .await
        .expect("official async-nats S119 typed reset seq 2");
    let info_after_reset_two = s119_consumer_info(&client, "S119", "C1").await;
    let second_pull = s119_pull_one(&client, "S119", "C1").await;
    let info_after_second_ack = s119_wait_ack_floor(&client, "S119", "C1", 2).await;
    let reset_floor = c1
        .reset(None)
        .await
        .expect("official async-nats S119 typed reset to ack floor");
    let info_after_reset_floor = s119_consumer_info(&client, "S119", "C1").await;
    let third_pull = s119_pull_one(&client, "S119", "C1").await;
    let info_after_third_ack = s119_wait_ack_floor(&client, "S119", "C1", 3).await;
    let reset_flow = json!({
        "case": "reset_flow",
        "first_pull": first_pull,
        "info_after_first_ack": info_after_first_ack,
        "typed_reset_two_seq": reset_two.reset_seq,
        "info_after_reset_two": info_after_reset_two,
        "second_pull": second_pull,
        "info_after_second_ack": info_after_second_ack,
        "typed_reset_floor_seq": reset_floor.reset_seq,
        "info_after_reset_floor": info_after_reset_floor,
        "third_pull": third_pull,
        "info_after_third_ack": info_after_third_ack,
    });

    let _c2 = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C2".to_owned()),
            filter_subject: "s119.in".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::ByStartSequence {
                start_sequence: 2,
            },
            ..Default::default()
        })
        .await
        .expect("official async-nats S119 create C2");
    let below_start = s119_reset_raw(&client, "S119", "C2", r#"{"seq":1}"#).await;
    let exact_start = s119_reset_raw(&client, "S119", "C2", r#"{"seq":2}"#).await;
    let _c3 = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C3".to_owned()),
            filter_subject: "s119.in".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ..Default::default()
        })
        .await
        .expect("official async-nats S119 create C3");
    let not_allowed = s119_reset_raw(&client, "S119", "C3", r#"{"seq":2}"#).await;
    let policy_errors = json!({
        "case": "policy_errors",
        "below_start_seq": below_start,
        "exact_start_seq": exact_start,
        "new_policy_not_allowed": not_allowed,
    });

    for (subject, payload) in [
        ("s119.per.a", b"a1".as_slice()),
        ("s119.per.b", b"b1".as_slice()),
        ("s119.per.a", b"a2".as_slice()),
        ("s119.per.b", b"b2".as_slice()),
    ] {
        jetstream
            .publish(subject, payload.to_vec().into())
            .await
            .expect("official async-nats S119 last-per-subject publish request")
            .await
            .expect("official async-nats S119 last-per-subject publish ack");
    }
    let mut l1 = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("L1".to_owned()),
            filter_subject: "s119.per.>".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::LastPerSubject,
            ..Default::default()
        })
        .await
        .expect("official async-nats S119 create L1");
    let initial_info = s119_consumer_info(&client, "S119", "L1").await;
    let first_pull = s119_pull_one(&client, "S119", "L1").await;
    let info_after_first_ack = s119_wait_ack_floor(&client, "S119", "L1", 6).await;
    let l1_not_allowed = s119_reset_raw(&client, "S119", "L1", r#"{"seq":1}"#).await;
    let reset_floor_one = l1
        .reset(None)
        .await
        .expect("official async-nats S119 typed L1 reset to ack floor");
    let info_after_reset_floor_one = s119_consumer_info(&client, "S119", "L1").await;
    let second_pull = s119_pull_one(&client, "S119", "L1").await;
    let info_after_second_ack = s119_wait_ack_floor(&client, "S119", "L1", 7).await;
    let reset_floor_two = l1
        .reset(None)
        .await
        .expect("official async-nats S119 typed L1 second floor reset");
    let info_after_reset_floor_two = s119_consumer_info(&client, "S119", "L1").await;
    let last_per_subject = json!({
        "case": "last_per_subject",
        "initial_info": initial_info,
        "first_pull": first_pull,
        "info_after_first_ack": info_after_first_ack,
        "raw_reset_one_not_allowed": l1_not_allowed,
        "reset_floor_one_seq": reset_floor_one.reset_seq,
        "info_after_reset_floor_one": info_after_reset_floor_one,
        "second_pull": second_pull,
        "info_after_second_ack": info_after_second_ack,
        "reset_floor_two_seq": reset_floor_two.reset_seq,
        "info_after_reset_floor_two": info_after_reset_floor_two,
    });
    vec![reset_flow, policy_errors, last_per_subject]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_reset_and_delivery_state_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-consumer-reset-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S119 consumer reset server");
    let candidate_events = s119_reset_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 3, "S119 event count");
    let reset_flow = &candidate_events[0];
    assert_eq!(
        reset_flow["first_pull"],
        json!({"payload": "one", "stream_seq": 1})
    );
    assert_eq!(
        reset_flow["info_after_first_ack"]["ack_floor_stream_seq"],
        json!(1)
    );
    assert_eq!(
        reset_flow["info_after_first_ack"]["ack_floor_consumer_seq"],
        json!(1)
    );
    assert_eq!(reset_flow["typed_reset_two_seq"], json!(2));
    assert_eq!(
        reset_flow["info_after_reset_two"]["delivered_stream_seq"],
        json!(1)
    );
    assert_eq!(
        reset_flow["info_after_reset_two"]["delivered_consumer_seq"],
        json!(0)
    );
    assert_eq!(
        reset_flow["info_after_reset_two"]["ack_floor_stream_seq"],
        json!(1)
    );
    assert_eq!(
        reset_flow["info_after_reset_two"]["ack_floor_consumer_seq"],
        json!(0)
    );
    assert_eq!(reset_flow["info_after_reset_two"]["num_pending"], json!(2));
    assert_eq!(
        reset_flow["second_pull"],
        json!({"payload": "two", "stream_seq": 2})
    );
    assert_eq!(
        reset_flow["info_after_second_ack"]["ack_floor_stream_seq"],
        json!(2)
    );
    assert_eq!(
        reset_flow["info_after_second_ack"]["ack_floor_consumer_seq"],
        json!(1)
    );
    assert_eq!(reset_flow["typed_reset_floor_seq"], json!(3));
    assert_eq!(
        reset_flow["info_after_reset_floor"]["delivered_stream_seq"],
        json!(2)
    );
    assert_eq!(
        reset_flow["info_after_reset_floor"]["delivered_consumer_seq"],
        json!(0)
    );
    assert_eq!(
        reset_flow["info_after_reset_floor"]["ack_floor_stream_seq"],
        json!(2)
    );
    assert_eq!(
        reset_flow["info_after_reset_floor"]["num_pending"],
        json!(1)
    );
    assert_eq!(
        reset_flow["third_pull"],
        json!({"payload": "three", "stream_seq": 3})
    );
    assert_eq!(
        reset_flow["info_after_third_ack"]["ack_floor_stream_seq"],
        json!(3)
    );
    assert_eq!(reset_flow["info_after_third_ack"]["num_pending"], json!(0));

    let policy_errors = &candidate_events[1];
    for field in ["below_start_seq", "new_policy_not_allowed"] {
        assert_eq!(
            policy_errors[field]["type"],
            json!("io.nats.jetstream.api.v1.consumer_reset_response"),
            "S119 {field}"
        );
        assert_eq!(policy_errors[field]["error_present"], json!(true));
        assert_eq!(policy_errors[field]["error"]["code"], json!(400));
        assert_eq!(policy_errors[field]["error"]["err_code"], json!(10204));
        assert_eq!(policy_errors[field]["reset_seq"], json!(0));
    }
    assert_eq!(
        policy_errors["below_start_seq"]["error"]["description"],
        json!("invalid reset: below start seq")
    );
    assert_eq!(
        policy_errors["new_policy_not_allowed"]["error"]["description"],
        json!("invalid reset: not allowed")
    );
    assert_eq!(
        policy_errors["exact_start_seq"]["error_present"],
        json!(false)
    );
    assert_eq!(policy_errors["exact_start_seq"]["reset_seq"], json!(2));

    let last_per_subject = &candidate_events[2];
    assert_eq!(last_per_subject["initial_info"]["num_pending"], json!(2));
    assert_eq!(
        last_per_subject["first_pull"],
        json!({"payload": "a2", "stream_seq": 6})
    );
    assert_eq!(
        last_per_subject["raw_reset_one_not_allowed"]["type"],
        json!("io.nats.jetstream.api.v1.consumer_reset_response")
    );
    assert_eq!(
        last_per_subject["raw_reset_one_not_allowed"]["error_present"],
        json!(true)
    );
    assert_eq!(
        last_per_subject["raw_reset_one_not_allowed"]["error"]["err_code"],
        json!(10204)
    );
    assert_eq!(
        last_per_subject["raw_reset_one_not_allowed"]["error"]["description"],
        json!("invalid reset: not allowed")
    );
    assert_eq!(
        last_per_subject["raw_reset_one_not_allowed"]["reset_seq"],
        json!(0)
    );
    assert_eq!(last_per_subject["reset_floor_one_seq"], json!(7));
    assert_eq!(
        last_per_subject["info_after_reset_floor_one"]["delivered_stream_seq"],
        json!(6)
    );
    assert_eq!(
        last_per_subject["info_after_reset_floor_one"]["delivered_consumer_seq"],
        json!(0)
    );
    assert_eq!(
        last_per_subject["info_after_reset_floor_one"]["ack_floor_stream_seq"],
        json!(6)
    );
    assert_eq!(
        last_per_subject["info_after_reset_floor_one"]["ack_floor_consumer_seq"],
        json!(0)
    );
    assert_eq!(
        last_per_subject["info_after_reset_floor_one"]["num_pending"],
        json!(1)
    );
    assert_eq!(
        last_per_subject["second_pull"],
        json!({"payload": "b2", "stream_seq": 7})
    );
    assert_eq!(
        last_per_subject["info_after_second_ack"]["ack_floor_stream_seq"],
        json!(7)
    );
    assert_eq!(
        last_per_subject["info_after_second_ack"]["ack_floor_consumer_seq"],
        json!(1)
    );
    assert_eq!(
        last_per_subject["info_after_second_ack"]["num_pending"],
        json!(0)
    );
    assert_eq!(last_per_subject["reset_floor_two_seq"], json!(8));
    assert_eq!(
        last_per_subject["info_after_reset_floor_two"]["delivered_stream_seq"],
        json!(7)
    );
    assert_eq!(
        last_per_subject["info_after_reset_floor_two"]["delivered_consumer_seq"],
        json!(0)
    );
    assert_eq!(
        last_per_subject["info_after_reset_floor_two"]["ack_floor_stream_seq"],
        json!(7)
    );
    assert_eq!(
        last_per_subject["info_after_reset_floor_two"]["ack_floor_consumer_seq"],
        json!(0)
    );
    assert_eq!(
        last_per_subject["info_after_reset_floor_two"]["num_pending"],
        json!(0)
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S119");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events = s119_reset_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate consumer reset behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S119 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s120_message_time(client: &async_nats::Client, stream: &str, seq: u64) -> String {
    let response = client
        .request(
            format!("$JS.API.STREAM.MSG.GET.{stream}"),
            Bytes::copy_from_slice(format!("{{\"seq\":{seq}}}").as_bytes()),
        )
        .await
        .expect("official async-nats S120 message get");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S120 message get JSON");
    value["message"]["time"]
        .as_str()
        .expect("official async-nats S120 message time")
        .to_owned()
}

async fn s120_push_delivery(
    subscriber: &mut async_nats::Subscriber,
    client: &async_nats::Client,
) -> Value {
    let message = tokio::time::timeout(Duration::from_secs(2), subscriber.next())
        .await
        .expect("official async-nats S120 push delivery timed out")
        .expect("official async-nats S120 push subscriber ended");
    let reply = message
        .reply
        .expect("official async-nats S120 push ACK reply");
    let tokens: Vec<&str> = reply.as_str().split('.').collect();
    let stream_seq = tokens.get(5).and_then(|token| token.parse::<u64>().ok());
    let payload = String::from_utf8_lossy(&message.payload).to_string();
    client
        .publish(reply, Bytes::new())
        .await
        .expect("official async-nats S120 push ACK publish");
    client
        .flush()
        .await
        .expect("official async-nats S120 push ACK flush");
    json!({"payload": payload, "stream_seq": stream_seq})
}

async fn s120_reset_boundary_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s120-reset-boundaries")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S120 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S120".to_owned(),
            subjects: vec!["s120.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S120 create stream");
    for payload in [b"one".as_slice(), b"two".as_slice(), b"three".as_slice()] {
        jetstream
            .publish("s120.in", payload.to_vec().into())
            .await
            .expect("official async-nats S120 publish request")
            .await
            .expect("official async-nats S120 publish ack");
        // Keep message timestamps strictly increasing on Windows hosts whose
        // wall clock granularity can make adjacent publishes share a time.
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let _c1 = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "s120.in".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .expect("official async-nats S120 create C1");
    let first_pull = s119_pull_one(&client, "S120", "C1").await;
    let info_after_first_ack = s119_wait_ack_floor(&client, "S120", "C1", 1).await;
    let zero_empty = s119_reset_raw(&client, "S120", "C1", "").await;
    let zero_empty_object = s119_reset_raw(&client, "S120", "C1", "{}").await;
    let zero_null = s119_reset_raw(&client, "S120", "C1", "null").await;
    let zero_seq = s119_reset_raw(&client, "S120", "C1", r#"{"seq":0}"#).await;
    let zero_null_seq = s119_reset_raw(&client, "S120", "C1", r#"{"seq":null}"#).await;
    let info_after_zero = s119_consumer_info(&client, "S120", "C1").await;
    let error_array = s119_reset_raw(&client, "S120", "C1", "[1]").await;
    let error_string = s119_reset_raw(&client, "S120", "C1", r#"{"seq":"x"}"#).await;
    let error_negative = s119_reset_raw(&client, "S120", "C1", r#"{"seq":-1}"#).await;
    let error_float = s119_reset_raw(&client, "S120", "C1", r#"{"seq":1.5}"#).await;
    let error_bool = s119_reset_raw(&client, "S120", "C1", r#"{"seq":true}"#).await;
    let error_truncated = s119_reset_raw(&client, "S120", "C1", r#"{"seq":"#).await;
    let zero_and_errors = json!({
        "case": "zero_and_errors",
        "first_pull": first_pull,
        "info_after_first_ack": info_after_first_ack,
        "zero_empty": zero_empty,
        "zero_empty_object": zero_empty_object,
        "zero_null": zero_null,
        "zero_seq": zero_seq,
        "zero_null_seq": zero_null_seq,
        "info_after_zero": info_after_zero,
        "error_array": error_array,
        "error_string": error_string,
        "error_negative": error_negative,
        "error_float": error_float,
        "error_bool": error_bool,
        "error_truncated": error_truncated,
    });

    let message_time = s120_message_time(&client, "S120", 2).await;
    let start_time = time::OffsetDateTime::parse(
        &message_time,
        &time::format_description::well_known::Rfc3339,
    )
    .expect("official async-nats S120 parse message time");
    let _c2 = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C2".to_owned()),
            filter_subject: "s120.in".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::ByStartTime {
                start_time,
            },
            ..Default::default()
        })
        .await
        .expect("official async-nats S120 create C2");
    let by_start_time_below = s119_reset_raw(&client, "S120", "C2", r#"{"seq":1}"#).await;
    let by_start_time_exact = s119_reset_raw(&client, "S120", "C2", r#"{"seq":2}"#).await;
    let missing_consumer_timed_out = tokio::time::timeout(
        Duration::from_millis(500),
        client.request("$JS.API.CONSUMER.RESET.S120.MISSING", Bytes::new()),
    )
    .await
    .is_err();
    let missing_stream_timed_out = tokio::time::timeout(
        Duration::from_millis(500),
        client.request("$JS.API.CONSUMER.RESET.MISSING.C1", Bytes::new()),
    )
    .await
    .is_err();
    let by_start_time_and_missing = json!({
        "case": "by_start_time_and_missing",
        "by_start_time_below": by_start_time_below,
        "by_start_time_exact": by_start_time_exact,
        "missing_consumer_timed_out": missing_consumer_timed_out,
        "missing_stream_timed_out": missing_stream_timed_out,
    });

    let mut push_sub = client
        .subscribe("s120deliver")
        .await
        .expect("official async-nats S120 push subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S120 push flush");
    let mut p1 = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("P1".to_owned()),
            deliver_subject: "s120deliver".to_owned(),
            filter_subject: "s120.push".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .expect("official async-nats S120 create P1");
    jetstream
        .publish("s120.push", b"four".to_vec().into())
        .await
        .expect("official async-nats S120 push publish request")
        .await
        .expect("official async-nats S120 push publish ack");
    let first_push = s120_push_delivery(&mut push_sub, &client).await;
    let info_after_first_push_ack = s119_wait_ack_floor(&client, "S120", "P1", 4).await;
    let reset = p1
        .reset(Some(4))
        .await
        .expect("official async-nats S120 typed push reset");
    let second_push = s120_push_delivery(&mut push_sub, &client).await;
    let info_after_push_reset = s119_wait_ack_floor(&client, "S120", "P1", 4).await;
    let push_reset = json!({
        "case": "push_reset",
        "first_push": first_push,
        "info_after_first_push_ack": info_after_first_push_ack,
        "reset_seq": reset.reset_seq,
        "second_push": second_push,
        "info_after_push_reset": info_after_push_reset,
    });
    vec![zero_and_errors, by_start_time_and_missing, push_reset]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_reset_boundaries_and_push_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-consumer-reset-edge-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S120 consumer reset boundary server");
    let candidate_events = s120_reset_boundary_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 3, "S120 event count");
    let zero_and_errors = &candidate_events[0];
    assert_eq!(
        zero_and_errors["first_pull"],
        json!({"payload": "one", "stream_seq": 1})
    );
    for field in [
        "zero_empty",
        "zero_empty_object",
        "zero_null",
        "zero_seq",
        "zero_null_seq",
    ] {
        assert_eq!(
            zero_and_errors[field]["reset_seq"],
            json!(2),
            "S120 {field}"
        );
        assert_eq!(
            zero_and_errors[field]["error_present"],
            json!(false),
            "S120 {field}"
        );
    }
    assert_eq!(
        zero_and_errors["info_after_zero"]["ack_floor_stream_seq"],
        json!(1)
    );
    assert_eq!(
        zero_and_errors["info_after_zero"]["ack_floor_consumer_seq"],
        json!(0)
    );
    for field in [
        "error_array",
        "error_string",
        "error_negative",
        "error_float",
        "error_bool",
        "error_truncated",
    ] {
        assert_eq!(
            zero_and_errors[field]["error_present"],
            json!(true),
            "S120 {field}"
        );
        assert_eq!(
            zero_and_errors[field]["error"]["code"],
            json!(400),
            "S120 {field}"
        );
        assert_eq!(
            zero_and_errors[field]["error"]["err_code"],
            json!(10025),
            "S120 {field}"
        );
        assert_eq!(
            zero_and_errors[field]["reset_seq"],
            json!(0),
            "S120 {field}"
        );
    }

    let by_start_time_and_missing = &candidate_events[1];
    assert_eq!(
        by_start_time_and_missing["by_start_time_below"]["error"]["err_code"],
        json!(10204)
    );
    assert_eq!(
        by_start_time_and_missing["by_start_time_below"]["error"]["description"],
        json!("invalid reset: below start time")
    );
    assert_eq!(
        by_start_time_and_missing["by_start_time_below"]["reset_seq"],
        json!(0)
    );
    assert_eq!(
        by_start_time_and_missing["by_start_time_exact"]["reset_seq"],
        json!(2)
    );
    assert_eq!(
        by_start_time_and_missing["by_start_time_exact"]["error_present"],
        json!(false)
    );
    assert_eq!(
        by_start_time_and_missing["missing_consumer_timed_out"],
        json!(true)
    );
    assert_eq!(
        by_start_time_and_missing["missing_stream_timed_out"],
        json!(true)
    );

    let push_reset = &candidate_events[2];
    assert_eq!(
        push_reset["first_push"],
        json!({"payload": "four", "stream_seq": 4})
    );
    assert_eq!(push_reset["reset_seq"], json!(4));
    assert_eq!(
        push_reset["second_push"],
        json!({"payload": "four", "stream_seq": 4})
    );
    assert_eq!(
        push_reset["info_after_push_reset"]["ack_floor_stream_seq"],
        json!(4)
    );
    assert_eq!(
        push_reset["info_after_push_reset"]["ack_floor_consumer_seq"],
        json!(1)
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S120");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s120_reset_boundary_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate consumer reset boundary behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S120 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

fn s121_message_summary(message: &async_nats::Message) -> Value {
    let header = |name: &str| {
        message
            .headers
            .as_ref()
            .and_then(|headers| headers.get(name))
            .map(|value| value.as_str().to_owned())
    };
    let stream_seq = message
        .reply
        .as_ref()
        .and_then(|reply| reply.as_str().split('.').nth(5))
        .and_then(|token| token.parse::<u64>().ok());
    json!({
        "subject": message.subject.as_str(),
        "payload": String::from_utf8_lossy(&message.payload),
        "has_reply": message.reply.is_some(),
        "stream_seq": stream_seq,
        "status": message.status.as_ref().map(|status| status.to_string()),
        "description": message.description,
        "last_consumer": header("Nats-Last-Consumer"),
        "last_stream": header("Nats-Last-Stream"),
    })
}

async fn s121_next_message(subscriber: &mut async_nats::Subscriber) -> async_nats::Message {
    tokio::time::timeout(Duration::from_secs(3), subscriber.next())
        .await
        .expect("official async-nats S121 message timed out")
        .expect("official async-nats S121 subscriber ended")
}

async fn s121_push_heartbeat_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s121-push-heartbeat")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S121 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S121".to_owned(),
            subjects: vec!["s121.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S121 create stream");
    let mut heartbeat_sub = client
        .subscribe("s121deliver")
        .await
        .expect("official async-nats S121 heartbeat subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S121 flush");
    let _p1 = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("P1".to_owned()),
            deliver_subject: "s121deliver".to_owned(),
            filter_subject: "s121.in".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            idle_heartbeat: Duration::from_millis(250),
            ..Default::default()
        })
        .await
        .expect("official async-nats S121 create push consumer");
    let first_heartbeat = s121_next_message(&mut heartbeat_sub).await;
    let first_heartbeat_summary = s121_message_summary(&first_heartbeat);
    let initial_info = s119_consumer_info(&client, "S121", "P1").await;

    jetstream
        .publish("s121.in", Bytes::from_static(b"one"))
        .await
        .expect("official async-nats S121 publish request")
        .await
        .expect("official async-nats S121 publish ack");
    let mut delivery = None;
    for _ in 0..8 {
        let message = s121_next_message(&mut heartbeat_sub).await;
        if message.payload.as_ref() == b"one" {
            delivery = Some(message);
            break;
        }
    }
    let delivery = delivery.expect("official async-nats S121 delivery");
    let delivery_summary = s121_message_summary(&delivery);
    let reply = delivery
        .reply
        .expect("official async-nats S121 delivery ACK reply");
    client
        .publish(reply, Bytes::new())
        .await
        .expect("official async-nats S121 ACK publish");
    client
        .flush()
        .await
        .expect("official async-nats S121 ACK flush");
    let info_after_ack = s119_wait_ack_floor(&client, "S121", "P1", 1).await;
    let mut heartbeat_after_ack = None;
    for _ in 0..8 {
        let message = s121_next_message(&mut heartbeat_sub).await;
        let is_heartbeat = message
            .status
            .as_ref()
            .is_some_and(|status| *status == 100u16);
        let last_stream = message
            .headers
            .as_ref()
            .and_then(|headers| headers.get("Nats-Last-Stream"))
            .is_some_and(|value| value.as_str() == "1");
        if is_heartbeat && last_stream {
            heartbeat_after_ack = Some(s121_message_summary(&message));
            break;
        }
    }
    let heartbeat_after_ack =
        heartbeat_after_ack.expect("official async-nats S121 heartbeat after ack");
    vec![json!({
        "case": "push_idle_heartbeat",
        "first_heartbeat": first_heartbeat_summary,
        "initial_info": initial_info,
        "delivery": delivery_summary,
        "info_after_ack": info_after_ack,
        "heartbeat_after_ack": heartbeat_after_ack,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_idle_heartbeat_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-push-heartbeat-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S121 push heartbeat server");
    let candidate_events = s121_push_heartbeat_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S121 event count");
    let event = &candidate_events[0];
    assert_eq!(event["first_heartbeat"]["subject"], json!("s121deliver"));
    assert_eq!(event["first_heartbeat"]["payload"], json!(""));
    assert_eq!(event["first_heartbeat"]["has_reply"], json!(false));
    assert_eq!(event["first_heartbeat"]["last_consumer"], json!("0"));
    assert_eq!(event["first_heartbeat"]["last_stream"], json!("0"));
    assert_eq!(event["initial_info"]["num_pending"], json!(0));
    assert_eq!(event["delivery"]["payload"], json!("one"));
    assert_eq!(event["delivery"]["stream_seq"], json!(1));
    assert_eq!(event["delivery"]["has_reply"], json!(true));
    assert_eq!(event["info_after_ack"]["ack_floor_stream_seq"], json!(1));
    assert_eq!(event["info_after_ack"]["ack_floor_consumer_seq"], json!(1));
    assert_eq!(event["heartbeat_after_ack"]["payload"], json!(""));
    assert_eq!(event["heartbeat_after_ack"]["has_reply"], json!(false));
    assert_eq!(event["heartbeat_after_ack"]["last_consumer"], json!("1"));
    assert_eq!(event["heartbeat_after_ack"]["last_stream"], json!("1"));

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S121");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s121_push_heartbeat_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate push heartbeat behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S121 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

fn s122_control_summary(message: &async_nats::Message) -> Value {
    let header = |name: &str| {
        message
            .headers
            .as_ref()
            .and_then(|headers| headers.get(name))
            .map(|value| value.as_str().to_owned())
    };
    let stalled = header("Nats-Consumer-Stalled");
    let stalled_prefix = stalled.as_ref().and_then(|value| {
        let parts: Vec<&str> = value.split('.').collect();
        (parts.len() == 5 || parts.len() == 7).then(|| parts[..parts.len() - 1].join("."))
    });
    let (fc_reply_prefix, fc_reply_suffix_len, fc_reply_suffix_base62) =
        message.reply.as_ref().map_or((None, None, false), |reply| {
            let parts: Vec<&str> = reply.as_str().split('.').collect();
            if (parts.len() == 5 || parts.len() == 7) && parts[0] == "$JS" && parts[1] == "FC" {
                let suffix = parts[parts.len() - 1];
                (
                    Some(parts[..parts.len() - 1].join(".")),
                    Some(suffix.len()),
                    suffix
                        .chars()
                        .all(|character| character.is_ascii_alphanumeric()),
                )
            } else {
                (Some(reply.as_str().to_owned()), None, false)
            }
        });
    json!({
        "status": message.status.as_ref().map(|status| status.to_string()),
        "description": message.description,
        "payload_len": message.payload.len(),
        "has_reply": message.reply.is_some(),
        "fc_reply_prefix": fc_reply_prefix,
        "fc_reply_suffix_len": fc_reply_suffix_len,
        "fc_reply_suffix_base62": fc_reply_suffix_base62,
        "last_consumer": header("Nats-Last-Consumer"),
        "last_stream": header("Nats-Last-Stream"),
        "stalled_present": stalled.is_some(),
        "stalled_prefix": stalled_prefix,
    })
}

fn s122_delivery_summary(message: &async_nats::Message) -> Value {
    let stream_seq = message.reply.as_ref().and_then(|reply| {
        let tokens: Vec<&str> = reply.as_str().split('.').collect();
        let index = if tokens.len() >= 11 { 7 } else { 5 };
        tokens
            .get(index)
            .and_then(|token| token.parse::<u64>().ok())
    });
    json!({
        "payload_len": message.payload.len(),
        "stream_seq": stream_seq,
        "has_reply": message.reply.is_some(),
        "status": message.status.as_ref().map(|status| status.to_string()),
    })
}

async fn s122_raw_consumer_create(
    client: &async_nats::Client,
    stream: &str,
    name: &str,
    config: Value,
) -> Value {
    let payload = json!({"stream_name": stream, "config": config}).to_string();
    let response = client
        .request(
            format!("$JS.API.CONSUMER.CREATE.{stream}.{name}"),
            Bytes::from(payload),
        )
        .await
        .expect("official async-nats S122 raw consumer create");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S122 raw consumer create JSON");
    json!({
        "type": value["type"],
        "error": value["error"],
        "error_present": value.get("error").is_some(),
    })
}

async fn s122_flow_control_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s122-flow-control")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S122 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S122".to_owned(),
            subjects: vec!["s122.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S122 create stream");
    let bad_no_heartbeat = s122_raw_consumer_create(
        &client,
        "S122",
        "BAD_NO_HB",
        json!({
            "durable_name": "BAD_NO_HB",
            "deliver_subject": "s122bad1",
            "ack_policy": "explicit",
            "flow_control": true,
            "filter_subject": "s122.in",
        }),
    )
    .await;
    let bad_small_heartbeat = s122_raw_consumer_create(
        &client,
        "S122",
        "BAD_SMALL_HB",
        json!({
            "durable_name": "BAD_SMALL_HB",
            "deliver_subject": "s122bad2",
            "ack_policy": "explicit",
            "flow_control": true,
            "idle_heartbeat": 50_000_000u64,
            "filter_subject": "s122.in",
        }),
    )
    .await;
    let bad_pull_flow = s122_raw_consumer_create(
        &client,
        "S122",
        "BAD_PULL_FC",
        json!({
            "durable_name": "BAD_PULL_FC",
            "ack_policy": "explicit",
            "flow_control": true,
            "filter_subject": "s122.in",
        }),
    )
    .await;
    let bad_pull_heartbeat = s122_raw_consumer_create(
        &client,
        "S122",
        "BAD_PULL_HB",
        json!({
            "durable_name": "BAD_PULL_HB",
            "ack_policy": "explicit",
            "idle_heartbeat": 250_000_000u64,
            "filter_subject": "s122.in",
        }),
    )
    .await;
    let validation = json!({
        "case": "flow_control_config_validation",
        "bad_no_heartbeat": bad_no_heartbeat,
        "bad_small_heartbeat": bad_small_heartbeat,
        "bad_pull_flow": bad_pull_flow,
        "bad_pull_heartbeat": bad_pull_heartbeat,
    });

    let mut subscriber = client
        .subscribe("s122deliver")
        .await
        .expect("official async-nats S122 deliver subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S122 flush");
    let _p1 = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("P1".to_owned()),
            deliver_subject: "s122deliver".to_owned(),
            filter_subject: "s122.in".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            flow_control: true,
            idle_heartbeat: Duration::from_millis(250),
            ..Default::default()
        })
        .await
        .expect("official async-nats S122 create flow-controlled push consumer");
    let payload = vec![b'x'; 450_000];
    for _ in 0..7 {
        jetstream
            .publish("s122.in", payload.clone().into())
            .await
            .expect("official async-nats S122 publish request")
            .await
            .expect("official async-nats S122 publish ack");
    }

    let mut fc_reply = None;
    let mut fc_request_summary = Value::Null;
    let mut heartbeat_during_stall = Value::Null;
    let mut deliveries = 0u64;
    let mut last_delivery = Value::Null;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message =
            match tokio::time::timeout(remaining.min(Duration::from_secs(3)), subscriber.next())
                .await
            {
                Err(_) | Ok(None) => break,
                Ok(Some(message)) => message,
            };
        let status_100 = message
            .status
            .as_ref()
            .is_some_and(|status| *status == 100u16);
        if !status_100 {
            let reply = message
                .reply
                .clone()
                .expect("official async-nats S122 delivery ACK reply");
            last_delivery = s122_delivery_summary(&message);
            client
                .publish(reply, Bytes::new())
                .await
                .expect("official async-nats S122 delivery ACK");
            client
                .flush()
                .await
                .expect("official async-nats S122 delivery ACK flush");
            deliveries += 1;
        } else if message.reply.is_some() {
            if fc_request_summary.is_null() {
                fc_request_summary = s122_control_summary(&message);
                fc_reply = message.reply.clone();
            }
        } else {
            let last_stream = message
                .headers
                .as_ref()
                .and_then(|headers| headers.get("Nats-Last-Stream"))
                .and_then(|value| value.as_str().parse::<u64>().ok());
            let stalled = message
                .headers
                .as_ref()
                .and_then(|headers| headers.get("Nats-Consumer-Stalled"))
                .is_some();
            if stalled && last_stream == Some(deliveries) && deliveries >= 5 {
                heartbeat_during_stall = s122_control_summary(&message);
                break;
            }
        }
    }
    let fc_reply = fc_reply.expect("official async-nats S122 flow control request");
    let deliveries_before_release = deliveries;
    let heartbeat_during_stall = if heartbeat_during_stall.is_null() {
        panic!("official async-nats S122 stalled heartbeat not observed");
    } else {
        heartbeat_during_stall
    };
    client
        .publish(fc_reply, Bytes::new())
        .await
        .expect("official async-nats S122 flow control response");
    client
        .flush()
        .await
        .expect("official async-nats S122 flow control response flush");
    let release_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while deliveries < 7 && tokio::time::Instant::now() < release_deadline {
        let remaining = release_deadline.saturating_duration_since(tokio::time::Instant::now());
        let message =
            match tokio::time::timeout(remaining.min(Duration::from_secs(3)), subscriber.next())
                .await
            {
                Err(_) | Ok(None) => break,
                Ok(Some(message)) => message,
            };
        let status_100 = message
            .status
            .as_ref()
            .is_some_and(|status| *status == 100u16);
        if !status_100 {
            let reply = message
                .reply
                .clone()
                .expect("official async-nats S122 post-release ACK reply");
            last_delivery = s122_delivery_summary(&message);
            client
                .publish(reply, Bytes::new())
                .await
                .expect("official async-nats S122 post-release ACK");
            client
                .flush()
                .await
                .expect("official async-nats S122 post-release ACK flush");
            deliveries += 1;
        }
    }
    let info_after_all_ack = s119_wait_ack_floor(&client, "S122", "P1", 7).await;
    let flow = json!({
        "case": "push_flow_control",
        "fc_request": fc_request_summary,
        "heartbeat_during_stall": heartbeat_during_stall,
        "deliveries_at_stalled_heartbeat": deliveries_before_release,
        "deliveries_after_release": deliveries,
        "last_delivery": last_delivery,
        "info_after_all_ack": info_after_all_ack,
    });
    vec![validation, flow]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_flow_control_and_validation_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-push-flow-control-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S122 flow control server");
    let candidate_events = s122_flow_control_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 2, "S122 event count");
    let validation = &candidate_events[0];
    for (field, err_code, description) in [
        (
            "bad_no_heartbeat",
            10108,
            "consumer with flow control also needs heartbeats",
        ),
        (
            "bad_small_heartbeat",
            10083,
            "consumer idle heartbeat needs to be >= 100ms",
        ),
        (
            "bad_pull_flow",
            10089,
            "consumer flow control requires a push based consumer",
        ),
        (
            "bad_pull_heartbeat",
            10088,
            "consumer idle heartbeat requires a push based consumer",
        ),
    ] {
        assert_eq!(
            validation[field]["error"]["code"],
            json!(400),
            "S122 {field}"
        );
        assert_eq!(
            validation[field]["error"]["err_code"],
            json!(err_code),
            "S122 {field}"
        );
        assert_eq!(
            validation[field]["error"]["description"],
            json!(description),
            "S122 {field}"
        );
    }
    let flow = &candidate_events[1];
    assert_eq!(
        flow["fc_request"]["description"],
        json!("FlowControl Request")
    );
    assert_eq!(flow["fc_request"]["payload_len"], json!(0));
    assert_eq!(flow["fc_request"]["has_reply"], json!(true));
    assert_eq!(
        flow["fc_request"]["fc_reply_prefix"],
        json!("$JS.FC.S122.P1")
    );
    assert_eq!(flow["fc_request"]["fc_reply_suffix_len"], json!(4));
    assert_eq!(flow["fc_request"]["fc_reply_suffix_base62"], json!(true));
    assert_eq!(
        flow["heartbeat_during_stall"]["description"],
        json!("Idle Heartbeat")
    );
    assert_eq!(flow["heartbeat_during_stall"]["status"], json!("100"));
    assert_eq!(flow["heartbeat_during_stall"]["has_reply"], json!(false));
    assert_eq!(flow["heartbeat_during_stall"]["payload_len"], json!(0));
    assert_eq!(flow["heartbeat_during_stall"]["last_consumer"], json!("5"));
    assert_eq!(flow["heartbeat_during_stall"]["last_stream"], json!("5"));
    assert_eq!(
        flow["heartbeat_during_stall"]["stalled_present"],
        json!(true)
    );
    assert_eq!(
        flow["heartbeat_during_stall"]["stalled_prefix"],
        json!("$JS.FC.S122.P1")
    );
    assert_eq!(flow["deliveries_at_stalled_heartbeat"], json!(5));
    assert_eq!(flow["deliveries_after_release"], json!(7));
    assert_eq!(flow["last_delivery"]["payload_len"], json!(450000));
    assert_eq!(flow["last_delivery"]["stream_seq"], json!(7));
    assert_eq!(flow["last_delivery"]["has_reply"], json!(true));
    assert_eq!(flow["info_after_all_ack"]["ack_floor_stream_seq"], json!(7));
    assert_eq!(
        flow["info_after_all_ack"]["ack_floor_consumer_seq"],
        json!(7)
    );
    assert_eq!(flow["info_after_all_ack"]["num_pending"], json!(0));
    assert_eq!(flow["info_after_all_ack"]["num_ack_pending"], json!(0));

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S122");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s122_flow_control_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate push flow control behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S122 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s123_flow_control_v2_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s123-flow-control-v2")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S123 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S123".to_owned(),
            subjects: vec!["s123.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S123 create stream");
    let mut subscriber = client
        .subscribe("s123deliver")
        .await
        .expect("official async-nats S123 deliver subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S123 flush");
    let _p1 = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("P1".to_owned()),
            deliver_subject: "s123deliver".to_owned(),
            filter_subject: "s123.in".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            flow_control: true,
            idle_heartbeat: Duration::from_millis(250),
            ..Default::default()
        })
        .await
        .expect("official async-nats S123 create flow-controlled push consumer");
    let payload = vec![b'x'; 450_000];
    for _ in 0..4 {
        jetstream
            .publish("s123.in", payload.clone().into())
            .await
            .expect("official async-nats S123 publish request")
            .await
            .expect("official async-nats S123 publish ack");
    }
    let mut fc_reply = None;
    let mut fc_request_summary = Value::Null;
    let mut ack_format = Value::Null;
    let mut first_ack_prefix = Value::Null;
    let mut deliveries = 0u64;
    let mut last_delivery = Value::Null;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while tokio::time::Instant::now() < deadline
        && !(deliveries == 4 && !fc_request_summary.is_null())
    {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message =
            match tokio::time::timeout(remaining.min(Duration::from_secs(3)), subscriber.next())
                .await
            {
                Err(_) | Ok(None) => break,
                Ok(Some(message)) => message,
            };
        let status_100 = message
            .status
            .as_ref()
            .is_some_and(|status| *status == 100u16);
        if status_100 {
            if message.reply.is_some()
                && message.description.as_deref() == Some("FlowControl Request")
                && fc_request_summary.is_null()
            {
                fc_request_summary = s122_control_summary(&message);
                fc_reply = message.reply.clone();
            }
            continue;
        }
        let reply = message
            .reply
            .clone()
            .expect("official async-nats S123 delivery ACK reply");
        if first_ack_prefix.is_null() {
            let ack = s118_ack_reply_summary(reply.as_str());
            ack_format = ack["format"].clone();
            let tokens = ack["tokens"]
                .as_array()
                .expect("official async-nats S123 ACK tokens");
            first_ack_prefix = json!(tokens[..9].to_vec());
        }
        last_delivery = s122_delivery_summary(&message);
        client
            .publish(reply, Bytes::new())
            .await
            .expect("official async-nats S123 delivery ACK");
        client
            .flush()
            .await
            .expect("official async-nats S123 delivery ACK flush");
        deliveries += 1;
    }
    let fc_reply = fc_reply.expect("official async-nats S123 flow control request");
    let fc_request_summary = if fc_request_summary.is_null() {
        panic!("official async-nats S123 flow control request not observed");
    } else {
        fc_request_summary
    };
    client
        .publish(fc_reply, Bytes::new())
        .await
        .expect("official async-nats S123 flow control response");
    client
        .flush()
        .await
        .expect("official async-nats S123 flow control response flush");
    let info_after_all_ack = s119_wait_ack_floor(&client, "S123", "P1", 4).await;
    vec![json!({
        "case": "flow_control_v2",
        "fc_request": fc_request_summary,
        "ack_format": ack_format,
        "first_ack_prefix": first_ack_prefix,
        "deliveries": deliveries,
        "last_delivery": last_delivery,
        "info_after_all_ack": info_after_all_ack,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_flow_control_v2_subject_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-push-flow-v2-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\nfeature_flags {{\n  js_ack_fc_v2: true\n}}\njetstream {{\n  store_dir: \"{store_dir}\"\n  domain: \"s123-domain\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S123 flow control v2 server");
    let candidate_events = s123_flow_control_v2_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S123 event count");
    let event = &candidate_events[0];
    assert_eq!(
        event["fc_request"]["description"],
        json!("FlowControl Request")
    );
    assert_eq!(event["fc_request"]["payload_len"], json!(0));
    assert_eq!(event["fc_request"]["has_reply"], json!(true));
    assert_eq!(
        event["fc_request"]["fc_reply_prefix"],
        json!("$JS.FC.s123-domain.szMpdrwD.S123.P1")
    );
    assert_eq!(event["fc_request"]["fc_reply_suffix_len"], json!(4));
    assert_eq!(event["fc_request"]["fc_reply_suffix_base62"], json!(true));
    assert_eq!(event["ack_format"], json!("v2"));
    assert_eq!(
        event["first_ack_prefix"],
        json!([
            "$JS",
            "ACK",
            "s123-domain",
            "szMpdrwD",
            "S123",
            "P1",
            "1",
            "1",
            "1"
        ])
    );
    assert_eq!(event["deliveries"], json!(4));
    assert_eq!(event["last_delivery"]["payload_len"], json!(450000));
    assert_eq!(event["last_delivery"]["stream_seq"], json!(4));
    assert_eq!(
        event["info_after_all_ack"]["ack_floor_stream_seq"],
        json!(4)
    );
    assert_eq!(
        event["info_after_all_ack"]["ack_floor_consumer_seq"],
        json!(4)
    );
    assert_eq!(event["info_after_all_ack"]["num_pending"], json!(0));
    assert_eq!(event["info_after_all_ack"]["num_ack_pending"], json!(0));

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S123");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s123_flow_control_v2_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate push flow control v2 behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S123 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s124_flow_control_v2_empty_domain_scenario(
    tcp_port: u16,
    monitor_port: u16,
) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s124-flow-control-v2-empty")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S124 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S124".to_owned(),
            subjects: vec!["s124.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S124 create stream");
    let mut subscriber = client
        .subscribe("s124deliver")
        .await
        .expect("official async-nats S124 deliver subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S124 flush");
    let _p1 = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("P1".to_owned()),
            deliver_subject: "s124deliver".to_owned(),
            filter_subject: "s124.in".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            flow_control: true,
            idle_heartbeat: Duration::from_millis(250),
            ..Default::default()
        })
        .await
        .expect("official async-nats S124 create flow-controlled push consumer");
    let payload = vec![b'x'; 450_000];
    for _ in 0..6 {
        jetstream
            .publish("s124.in", payload.clone().into())
            .await
            .expect("official async-nats S124 publish request")
            .await
            .expect("official async-nats S124 publish ack");
    }
    let mut fc_reply = None;
    let mut fc_request_summary = Value::Null;
    let mut ack_format = Value::Null;
    let mut first_ack_prefix = Value::Null;
    let mut deliveries = 0u64;
    let mut last_delivery = Value::Null;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while tokio::time::Instant::now() < deadline
        && !(deliveries >= 5 && !fc_request_summary.is_null())
    {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message =
            match tokio::time::timeout(remaining.min(Duration::from_secs(3)), subscriber.next())
                .await
            {
                Err(_) | Ok(None) => break,
                Ok(Some(message)) => message,
            };
        let status_100 = message
            .status
            .as_ref()
            .is_some_and(|status| *status == 100u16);
        if status_100 {
            if message.reply.is_some()
                && message.description.as_deref() == Some("FlowControl Request")
                && fc_request_summary.is_null()
            {
                fc_request_summary = s122_control_summary(&message);
                fc_reply = message.reply.clone();
            }
            continue;
        }
        let reply = message
            .reply
            .clone()
            .expect("official async-nats S124 delivery ACK reply");
        if first_ack_prefix.is_null() {
            let ack = s118_ack_reply_summary(reply.as_str());
            ack_format = ack["format"].clone();
            let tokens = ack["tokens"]
                .as_array()
                .expect("official async-nats S124 ACK tokens");
            first_ack_prefix = json!(tokens[..9].to_vec());
        }
        last_delivery = s122_delivery_summary(&message);
        client
            .publish(reply, Bytes::new())
            .await
            .expect("official async-nats S124 delivery ACK");
        client
            .flush()
            .await
            .expect("official async-nats S124 delivery ACK flush");
        deliveries += 1;
    }
    let fc_reply = fc_reply.expect("official async-nats S124 flow control request");
    let fc_request_summary = if fc_request_summary.is_null() {
        panic!("official async-nats S124 flow control request not observed");
    } else {
        fc_request_summary
    };
    let fc_parts: Vec<&str> = fc_reply.as_str().split('.').collect();
    assert_eq!(fc_parts.len(), 7, "S124 v2 FC reply tokens");
    let actual_suffix = fc_parts[6];
    let wrong_suffix = if actual_suffix == "0000" {
        "1111"
    } else {
        "0000"
    };
    let wrong_fc_reply = format!("{}.{wrong_suffix}", fc_parts[..6].join("."));
    let deliveries_at_stall = deliveries;
    client
        .publish(wrong_fc_reply, Bytes::new())
        .await
        .expect("official async-nats S124 wrong FC response");
    client
        .flush()
        .await
        .expect("official async-nats S124 wrong FC response flush");
    let wrong_deadline = tokio::time::Instant::now() + Duration::from_millis(400);
    loop {
        let remaining = wrong_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        let message = match tokio::time::timeout(remaining, subscriber.next()).await {
            Err(_) | Ok(None) => break,
            Ok(Some(message)) => message,
        };
        let status_100 = message
            .status
            .as_ref()
            .is_some_and(|status| *status == 100u16);
        if status_100 {
            continue;
        }
        let reply = message
            .reply
            .clone()
            .expect("official async-nats S124 wrong-response ACK reply");
        last_delivery = s122_delivery_summary(&message);
        client
            .publish(reply, Bytes::new())
            .await
            .expect("official async-nats S124 wrong-response delivery ACK");
        client
            .flush()
            .await
            .expect("official async-nats S124 wrong-response delivery ACK flush");
        deliveries += 1;
    }
    let deliveries_after_wrong_response = deliveries;
    client
        .publish(fc_reply, Bytes::new())
        .await
        .expect("official async-nats S124 correct FC response");
    client
        .flush()
        .await
        .expect("official async-nats S124 correct FC response flush");
    let release_deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    while deliveries < 6 && tokio::time::Instant::now() < release_deadline {
        let remaining = release_deadline.saturating_duration_since(tokio::time::Instant::now());
        let message =
            match tokio::time::timeout(remaining.min(Duration::from_secs(3)), subscriber.next())
                .await
            {
                Err(_) | Ok(None) => break,
                Ok(Some(message)) => message,
            };
        let status_100 = message
            .status
            .as_ref()
            .is_some_and(|status| *status == 100u16);
        if status_100 {
            continue;
        }
        let reply = message
            .reply
            .clone()
            .expect("official async-nats S124 post-release ACK reply");
        last_delivery = s122_delivery_summary(&message);
        client
            .publish(reply, Bytes::new())
            .await
            .expect("official async-nats S124 post-release ACK");
        client
            .flush()
            .await
            .expect("official async-nats S124 post-release ACK flush");
        deliveries += 1;
    }
    let info_after_all_ack = s119_wait_ack_floor(&client, "S124", "P1", 6).await;
    vec![json!({
        "case": "flow_control_v2_empty_domain_wrong_fcid",
        "fc_request": fc_request_summary,
        "ack_format": ack_format,
        "first_ack_prefix": first_ack_prefix,
        "deliveries_at_stall": deliveries_at_stall,
        "deliveries_after_wrong_response": deliveries_after_wrong_response,
        "deliveries_after_correct_response": deliveries,
        "last_delivery": last_delivery,
        "info_after_all_ack": info_after_all_ack,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_flow_control_v2_empty_domain_and_wrong_fcid_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-push-flow-v2-empty-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\nfeature_flags {{\n  js_ack_fc_v2: true\n}}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S124 flow control v2 empty domain server");
    let candidate_events = s124_flow_control_v2_empty_domain_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S124 event count");
    let event = &candidate_events[0];
    assert_eq!(
        event["fc_request"]["fc_reply_prefix"],
        json!("$JS.FC._.szMpdrwD.S124.P1")
    );
    assert_eq!(event["fc_request"]["fc_reply_suffix_len"], json!(4));
    assert_eq!(event["fc_request"]["fc_reply_suffix_base62"], json!(true));
    assert_eq!(event["ack_format"], json!("v2"));
    assert_eq!(
        event["first_ack_prefix"],
        json!(["$JS", "ACK", "_", "szMpdrwD", "S124", "P1", "1", "1", "1"])
    );
    assert_eq!(event["deliveries_at_stall"], json!(5));
    assert_eq!(event["deliveries_after_wrong_response"], json!(5));
    assert_eq!(event["deliveries_after_correct_response"], json!(6));
    assert_eq!(event["last_delivery"]["payload_len"], json!(450000));
    assert_eq!(event["last_delivery"]["stream_seq"], json!(6));
    assert_eq!(
        event["info_after_all_ack"]["ack_floor_stream_seq"],
        json!(6)
    );
    assert_eq!(
        event["info_after_all_ack"]["ack_floor_consumer_seq"],
        json!(6)
    );
    assert_eq!(event["info_after_all_ack"]["num_pending"], json!(0));
    assert_eq!(event["info_after_all_ack"]["num_ack_pending"], json!(0));

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S124");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s124_flow_control_v2_empty_domain_scenario(reference_tcp_port, reference_monitor_port)
                .await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate push flow control v2 empty-domain/wrong-fcid behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S124 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

fn s125_config_summary(config: &Value) -> Value {
    json!({
        "ack_policy": config["ack_policy"],
        "flow_control": config["flow_control"],
        "idle_heartbeat": config["idle_heartbeat"],
        "ack_wait_present": config.get("ack_wait").is_some(),
        "max_ack_pending": config["max_ack_pending"],
        "max_deliver": config["max_deliver"],
    })
}

async fn s125_consumer_config_summary(
    client: &async_nats::Client,
    stream: &str,
    consumer: &str,
) -> Value {
    let response = client
        .request(
            format!("$JS.API.CONSUMER.INFO.{stream}.{consumer}"),
            Bytes::new(),
        )
        .await
        .expect("official async-nats S125 consumer info");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S125 consumer info JSON");
    s125_config_summary(&value["config"])
}

async fn s125_consumer_state_summary(
    client: &async_nats::Client,
    stream: &str,
    consumer: &str,
) -> Value {
    let response = client
        .request(
            format!("$JS.API.CONSUMER.INFO.{stream}.{consumer}"),
            Bytes::new(),
        )
        .await
        .expect("official async-nats S125 consumer state info");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S125 consumer state JSON");
    json!({
        "delivered_stream_seq": value["delivered"]["stream_seq"],
        "delivered_consumer_seq": value["delivered"]["consumer_seq"],
        "ack_floor_stream_seq": value["ack_floor"]["stream_seq"],
        "ack_floor_consumer_seq": value["ack_floor"]["consumer_seq"],
        "num_pending": value["num_pending"],
        "num_ack_pending": value["num_ack_pending"],
        "num_redelivered": value["num_redelivered"],
    })
}

async fn s125_raw_consumer_create(
    client: &async_nats::Client,
    stream: &str,
    name: &str,
    config: Value,
    pedantic: bool,
) -> Value {
    let payload =
        json!({"stream_name": stream, "config": config, "pedantic": pedantic}).to_string();
    let response = client
        .request(
            format!("$JS.API.CONSUMER.CREATE.{stream}.{name}"),
            Bytes::from(payload),
        )
        .await
        .expect("official async-nats S125 raw consumer create");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S125 raw consumer create JSON");
    json!({
        "type": value["type"],
        "error": value["error"],
        "error_present": value.get("error").is_some(),
    })
}

async fn s125_ack_flow_control_config_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s125-ack-flow-control")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S125 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S125".to_owned(),
            subjects: vec!["s125.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S125 create stream");

    // Only the deliver subject and ack policy are required; the server fills
    // flow_control=true, idle_heartbeat=1s, max_ack_pending=1000, max_deliver=-1
    // and leaves ack_wait unset for AckFlowControl.
    let _default = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("DEFAULT".to_owned()),
            deliver_subject: "s125default".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::FlowControl,
            ..Default::default()
        })
        .await
        .expect("official async-nats S125 typed flow-control consumer");
    let typed_defaults = s125_consumer_config_summary(&client, "S125", "DEFAULT").await;

    let err_no_push = s125_raw_consumer_create(
        &client,
        "S125",
        "ERR_PUSH",
        json!({"durable_name": "ERR_PUSH", "ack_policy": "flow_control"}),
        false,
    )
    .await;
    let err_requires_fc = s125_raw_consumer_create(
        &client,
        "S125",
        "ERR_FC",
        json!({
            "durable_name": "ERR_FC",
            "deliver_subject": "s125err",
            "ack_policy": "flow_control",
            "flow_control": false,
            "idle_heartbeat": 1_000_000_000u64,
            "max_ack_pending": 1000,
        }),
        true,
    )
    .await;
    let err_heartbeat_zero = s125_raw_consumer_create(
        &client,
        "S125",
        "ERR_HB0",
        json!({
            "durable_name": "ERR_HB0",
            "deliver_subject": "s125err",
            "ack_policy": "flow_control",
            "flow_control": true,
            "max_ack_pending": 1000,
        }),
        true,
    )
    .await;
    let err_heartbeat_short = s125_raw_consumer_create(
        &client,
        "S125",
        "ERR_HBS",
        json!({
            "durable_name": "ERR_HBS",
            "deliver_subject": "s125err",
            "ack_policy": "flow_control",
            "flow_control": true,
            "idle_heartbeat": 500_000_000u64,
            "max_ack_pending": 1000,
        }),
        false,
    )
    .await;
    let err_heartbeat_long = s125_raw_consumer_create(
        &client,
        "S125",
        "ERR_HBL",
        json!({
            "durable_name": "ERR_HBL",
            "deliver_subject": "s125err",
            "ack_policy": "flow_control",
            "flow_control": true,
            "idle_heartbeat": 61_000_000_000u64,
            "max_ack_pending": 1000,
        }),
        false,
    )
    .await;
    let err_no_max_ack = s125_raw_consumer_create(
        &client,
        "S125",
        "ERR_MAXACK",
        json!({
            "durable_name": "ERR_MAXACK",
            "deliver_subject": "s125err",
            "ack_policy": "flow_control",
            "flow_control": true,
            "idle_heartbeat": 1_000_000_000u64,
            "max_ack_pending": -1,
        }),
        false,
    )
    .await;
    let err_ack_wait = s125_raw_consumer_create(
        &client,
        "S125",
        "ERR_ACKWAIT",
        json!({
            "durable_name": "ERR_ACKWAIT",
            "deliver_subject": "s125err",
            "ack_policy": "flow_control",
            "flow_control": true,
            "idle_heartbeat": 1_000_000_000u64,
            "max_ack_pending": 1000,
            "ack_wait": 1_000_000_000u64,
        }),
        false,
    )
    .await;
    let err_backoff = s125_raw_consumer_create(
        &client,
        "S125",
        "ERR_BACKOFF",
        json!({
            "durable_name": "ERR_BACKOFF",
            "deliver_subject": "s125err",
            "ack_policy": "flow_control",
            "flow_control": true,
            "idle_heartbeat": 1_000_000_000u64,
            "max_ack_pending": 1000,
            "backoff": [1_000_000_000u64, 2_000_000_000u64],
        }),
        false,
    )
    .await;
    let err_max_deliver = s125_raw_consumer_create(
        &client,
        "S125",
        "ERR_MAXDELIVER",
        json!({
            "durable_name": "ERR_MAXDELIVER",
            "deliver_subject": "s125err",
            "ack_policy": "flow_control",
            "flow_control": true,
            "idle_heartbeat": 1_000_000_000u64,
            "max_ack_pending": 1000,
            "max_deliver": 1,
        }),
        false,
    )
    .await;

    let pedantic_created = s125_raw_consumer_create(
        &client,
        "S125",
        "PEDANTIC",
        json!({
            "durable_name": "PEDANTIC",
            "deliver_subject": "s125pedantic",
            "ack_policy": "flow_control",
            "flow_control": true,
            "idle_heartbeat": 1_000_000_000u64,
            "max_ack_pending": 1000,
        }),
        true,
    )
    .await;
    let pedantic_config = s125_consumer_config_summary(&client, "S125", "PEDANTIC").await;
    let zero_deliver_created = s125_raw_consumer_create(
        &client,
        "S125",
        "ZERO",
        json!({
            "durable_name": "ZERO",
            "deliver_subject": "s125zero",
            "ack_policy": "flow_control",
            "max_deliver": 0,
        }),
        false,
    )
    .await;
    let zero_deliver_config = s125_consumer_config_summary(&client, "S125", "ZERO").await;

    // Upstream does not subscribe the ACK reply subjects for AckFlowControl.
    // Publishing +ACK or an empty ACK must not advance the ack floor, and the
    // zero AckWait must not schedule pending redelivery.
    let mut subscriber = client
        .subscribe("s125acks")
        .await
        .expect("official async-nats S125 ack subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S125 flush");
    let acks_created = s125_raw_consumer_create(
        &client,
        "S125",
        "ACKS",
        json!({
            "durable_name": "ACKS",
            "deliver_subject": "s125acks",
            "ack_policy": "flow_control",
            "flow_control": true,
            "idle_heartbeat": 1_000_000_000u64,
            "max_ack_pending": 1000,
        }),
        false,
    )
    .await;
    client
        .publish("s125.ack.one", Bytes::from_static(b"one"))
        .await
        .expect("official async-nats S125 publish one");
    client
        .publish("s125.ack.two", Bytes::from_static(b"two"))
        .await
        .expect("official async-nats S125 publish two");
    client
        .flush()
        .await
        .expect("official async-nats S125 publish flush");
    let mut ack_subjects: Vec<String> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while ack_subjects.len() < 2 {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message =
            match tokio::time::timeout(remaining.min(Duration::from_secs(2)), subscriber.next())
                .await
            {
                Err(_) | Ok(None) => break,
                Ok(Some(message)) => message,
            };
        if message.status.is_some() {
            continue;
        }
        if let Some(reply) = message.reply {
            ack_subjects.push(reply.to_string());
        }
    }
    assert_eq!(
        ack_subjects.len(),
        2,
        "S125 expects two flow-control deliveries"
    );
    let ack_subject_tokens = ack_subjects[0].split('.').count();
    let ack_subject_prefix = ack_subjects[0]
        .split('.')
        .take(4)
        .collect::<Vec<_>>()
        .join(".");
    client
        .publish(ack_subjects[0].clone(), Bytes::from_static(b"+ACK"))
        .await
        .expect("official async-nats S125 publish +ACK");
    client
        .publish(ack_subjects[1].clone(), Bytes::new())
        .await
        .expect("official async-nats S125 publish empty ACK");
    client
        .flush()
        .await
        .expect("official async-nats S125 ACK publish flush");
    let info_after_ack_publish = s125_consumer_state_summary(&client, "S125", "ACKS").await;
    let wait_deadline = tokio::time::Instant::now() + Duration::from_millis(300);
    let mut extra_deliveries = 0u64;
    while let Ok(Some(message)) = tokio::time::timeout_at(wait_deadline, subscriber.next()).await {
        if message.status.is_none() {
            extra_deliveries += 1;
        }
    }
    let info_after_wait = s125_consumer_state_summary(&client, "S125", "ACKS").await;

    vec![json!({
        "typed_defaults": typed_defaults,
        "err_no_push": err_no_push,
        "err_requires_fc": err_requires_fc,
        "err_heartbeat_zero": err_heartbeat_zero,
        "err_heartbeat_short": err_heartbeat_short,
        "err_heartbeat_long": err_heartbeat_long,
        "err_no_max_ack": err_no_max_ack,
        "err_ack_wait": err_ack_wait,
        "err_backoff": err_backoff,
        "err_max_deliver": err_max_deliver,
        "pedantic_created": pedantic_created,
        "pedantic_config": pedantic_config,
        "zero_deliver_created": zero_deliver_created,
        "zero_deliver_config": zero_deliver_config,
        "acks_created": acks_created,
        "ack_subject_tokens": ack_subject_tokens,
        "ack_subject_prefix": ack_subject_prefix,
        "info_after_ack_publish": info_after_ack_publish,
        "extra_deliveries_during_wait": extra_deliveries,
        "info_after_wait": info_after_wait,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ack_flow_control_config_and_ack_subject_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-ack-flow-control-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S125 ack flow control server");
    let candidate_events = s125_ack_flow_control_config_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S125 event count");
    let event = &candidate_events[0];
    assert_eq!(
        event["typed_defaults"],
        json!({
            "ack_policy": "flow_control",
            "flow_control": true,
            "idle_heartbeat": 1_000_000_000u64,
            "ack_wait_present": false,
            "max_ack_pending": 1000,
            "max_deliver": -1,
        })
    );
    for (field, err_code, description) in [
        (
            "err_no_push",
            10218,
            "flow control ack policy requires a push based consumer",
        ),
        (
            "err_requires_fc",
            10219,
            "flow control ack policy requires flow control",
        ),
        (
            "err_heartbeat_zero",
            10052,
            "flow control ack policy heartbeat needs to be between 1s and 1m0s",
        ),
        (
            "err_heartbeat_short",
            10052,
            "flow control ack policy heartbeat needs to be between 1s and 1m0s",
        ),
        (
            "err_heartbeat_long",
            10052,
            "flow control ack policy heartbeat needs to be between 1s and 1m0s",
        ),
        (
            "err_no_max_ack",
            10220,
            "flow control ack policy requires max ack pending",
        ),
        (
            "err_ack_wait",
            10221,
            "flow control ack policy requires unset ack wait",
        ),
        (
            "err_backoff",
            10221,
            "flow control ack policy requires unset ack wait",
        ),
        (
            "err_max_deliver",
            10222,
            "flow control ack policy requires unset max deliver",
        ),
    ] {
        assert_eq!(
            event[field]["error"]["code"],
            json!(if field.starts_with("err_heartbeat") {
                500
            } else {
                400
            }),
            "S125 {field} error code"
        );
        assert_eq!(
            event[field]["error"]["err_code"],
            json!(err_code),
            "S125 {field} err_code"
        );
        assert_eq!(
            event[field]["error"]["description"],
            json!(description),
            "S125 {field} description"
        );
        assert_eq!(event[field]["error_present"], json!(true), "S125 {field}");
        assert_eq!(
            event[field]["type"],
            json!("io.nats.jetstream.api.v1.consumer_create_response"),
            "S125 {field} type"
        );
    }
    assert_eq!(event["pedantic_created"]["error_present"], json!(false));
    assert_eq!(
        event["pedantic_config"],
        json!({
            "ack_policy": "flow_control",
            "flow_control": true,
            "idle_heartbeat": 1_000_000_000u64,
            "ack_wait_present": false,
            "max_ack_pending": 1000,
            "max_deliver": -1,
        })
    );
    assert_eq!(event["zero_deliver_created"]["error_present"], json!(false));
    assert_eq!(
        event["zero_deliver_config"],
        json!({
            "ack_policy": "flow_control",
            "flow_control": true,
            "idle_heartbeat": 1_000_000_000u64,
            "ack_wait_present": false,
            "max_ack_pending": 1000,
            "max_deliver": -1,
        })
    );
    assert_eq!(event["acks_created"]["error_present"], json!(false));
    assert_eq!(event["ack_subject_tokens"], json!(9));
    assert_eq!(event["ack_subject_prefix"], json!("$JS.ACK.S125.ACKS"));
    assert_eq!(
        event["info_after_ack_publish"],
        json!({
            "delivered_stream_seq": 2,
            "delivered_consumer_seq": 2,
            "ack_floor_stream_seq": 0,
            "ack_floor_consumer_seq": 0,
            "num_pending": 0,
            "num_ack_pending": 2,
            "num_redelivered": 0,
        })
    );
    assert_eq!(event["extra_deliveries_during_wait"], json!(0));
    assert_eq!(
        event["info_after_wait"], event["info_after_ack_publish"],
        "S125 zero AckWait must not redeliver pending flow-control messages"
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S125");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s125_ack_flow_control_config_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate ack_policy=flow_control config behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S125 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s126_flow_control_ack_headers_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s126-flow-control-ack-headers")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S126 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S126".to_owned(),
            subjects: vec!["s126.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S126 create stream");
    let mut subscriber = client
        .subscribe("s126deliver")
        .await
        .expect("official async-nats S126 deliver subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S126 flush");
    let _consumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("ACKFC".to_owned()),
            deliver_subject: "s126deliver".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::FlowControl,
            flow_control: true,
            idle_heartbeat: Duration::from_secs(1),
            max_ack_pending: 2,
            ..Default::default()
        })
        .await
        .expect("official async-nats S126 create flow-control ack consumer");
    for index in 1..=5u64 {
        jetstream
            .publish("s126.in", format!("m{index}").into())
            .await
            .expect("official async-nats S126 publish request")
            .await
            .expect("official async-nats S126 publish ack");
    }

    let mut deliveries: Vec<u64> = Vec::new();
    let mut last_consumer = 0u64;
    let mut last_stream = 0u64;
    let mut fc_after_deliveries: Vec<usize> = Vec::new();
    let mut floor_after_response: Vec<u64> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message =
            match tokio::time::timeout(remaining.min(Duration::from_secs(3)), subscriber.next())
                .await
            {
                Err(_) | Ok(None) => break,
                Ok(Some(message)) => message,
            };
        if message
            .status
            .as_ref()
            .is_some_and(|status| *status == 100u16)
        {
            let Some(reply) = message.reply.clone() else {
                continue;
            };
            fc_after_deliveries.push(deliveries.len());
            let mut headers = async_nats::HeaderMap::new();
            headers.insert("Nats-Last-Consumer", last_consumer.to_string());
            headers.insert("Nats-Last-Stream", last_stream.to_string());
            client
                .publish_with_headers(reply, headers, Bytes::new())
                .await
                .expect("official async-nats S126 publish flow-control response");
            client
                .flush()
                .await
                .expect("official async-nats S126 flow-control response flush");
            let poll_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            let floor = loop {
                let info = s125_consumer_state_summary(&client, "S126", "ACKFC").await;
                let floor = info["ack_floor_stream_seq"].as_u64().unwrap_or(0);
                if floor == last_stream || tokio::time::Instant::now() >= poll_deadline {
                    break floor;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            floor_after_response.push(floor);
            if last_stream == 5 && floor == 5 {
                break;
            }
            continue;
        }
        if message.status.is_some() {
            continue;
        }
        if let Some(reply) = message.reply.as_deref() {
            let tokens: Vec<&str> = reply.split('.').collect();
            let stream_seq = tokens
                .get(5)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            let consumer_seq = tokens
                .get(6)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            deliveries.push(stream_seq);
            last_stream = stream_seq;
            last_consumer = consumer_seq;
        }
    }
    let final_info = s125_consumer_state_summary(&client, "S126", "ACKFC").await;
    vec![json!({
        "deliveries": deliveries,
        "fc_after_deliveries": fc_after_deliveries,
        "floor_after_response": floor_after_response,
        "final_info": final_info,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ack_flow_control_response_headers_ack_all_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "js-flow-control-ack-headers-{}",
            std::process::id()
        ));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S126 flow-control ack headers server");
    let candidate_events = s126_flow_control_ack_headers_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S126 event count");
    let event = &candidate_events[0];
    assert_eq!(event["deliveries"], json!([1, 2, 3, 4, 5]));
    assert_eq!(event["fc_after_deliveries"], json!([2, 4, 5]));
    assert_eq!(event["floor_after_response"], json!([2, 4, 5]));
    assert_eq!(
        event["final_info"],
        json!({
            "delivered_stream_seq": 5,
            "delivered_consumer_seq": 5,
            "ack_floor_stream_seq": 5,
            "ack_floor_consumer_seq": 5,
            "num_pending": 0,
            "num_ack_pending": 0,
            "num_redelivered": 0,
        })
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S126");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s126_flow_control_ack_headers_scenario(reference_tcp_port, reference_monitor_port)
                .await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate ack_policy=flow_control response header AckAll behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S126 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s127_flow_control_eos_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s127-flow-control-eos")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S127 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S127".to_owned(),
            subjects: vec!["s127.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S127 create stream");
    let mut subscriber = client
        .subscribe("s127deliver")
        .await
        .expect("official async-nats S127 deliver subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S127 flush");
    let _consumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("EOSFC".to_owned()),
            deliver_subject: "s127deliver".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::FlowControl,
            flow_control: true,
            idle_heartbeat: Duration::from_secs(3),
            max_ack_pending: 10,
            ..Default::default()
        })
        .await
        .expect("official async-nats S127 create flow-control ack consumer");
    for index in 1..=3u64 {
        jetstream
            .publish("s127.in", format!("m{index}").into())
            .await
            .expect("official async-nats S127 publish request")
            .await
            .expect("official async-nats S127 publish ack");
    }

    let mut deliveries: Vec<u64> = Vec::new();
    let mut last_consumer = 0u64;
    let mut last_stream = 0u64;
    let mut fc_after_deliveries: Vec<usize> = Vec::new();
    let mut heartbeats_before_first_fc = 0usize;
    let mut floor_after_response: Vec<u64> = Vec::new();
    let mut info_after_response = Value::Null;
    let mut fc_after_ack = 0usize;
    let mut control_after_ack = Value::Null;
    let mut acknowledged = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message = match tokio::time::timeout(remaining, subscriber.next()).await {
            Err(_) | Ok(None) => break,
            Ok(Some(message)) => message,
        };
        if message
            .status
            .as_ref()
            .is_some_and(|status| *status == 100u16)
        {
            let Some(reply) = message.reply.clone() else {
                if acknowledged && control_after_ack.is_null() {
                    control_after_ack = json!("idle_heartbeat");
                    break;
                }
                if fc_after_deliveries.is_empty() {
                    heartbeats_before_first_fc += 1;
                }
                continue;
            };
            if acknowledged {
                fc_after_ack += 1;
                if control_after_ack.is_null() {
                    control_after_ack = json!("flow_control");
                }
                continue;
            }
            fc_after_deliveries.push(deliveries.len());
            let mut headers = async_nats::HeaderMap::new();
            headers.insert("Nats-Last-Consumer", last_consumer.to_string());
            headers.insert("Nats-Last-Stream", last_stream.to_string());
            client
                .publish_with_headers(reply, headers, Bytes::new())
                .await
                .expect("official async-nats S127 publish flow-control response");
            client
                .flush()
                .await
                .expect("official async-nats S127 flow-control response flush");
            let poll_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            let floor = loop {
                let info = s125_consumer_state_summary(&client, "S127", "EOSFC").await;
                let floor = info["ack_floor_stream_seq"].as_u64().unwrap_or(0);
                if floor == last_stream || tokio::time::Instant::now() >= poll_deadline {
                    break floor;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            floor_after_response.push(floor);
            info_after_response = s125_consumer_state_summary(&client, "S127", "EOSFC").await;
            acknowledged = true;
            continue;
        }
        if message.status.is_some() {
            continue;
        }
        if let Some(reply) = message.reply.as_deref() {
            let tokens: Vec<&str> = reply.split('.').collect();
            let stream_seq = tokens
                .get(5)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            let consumer_seq = tokens
                .get(6)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            deliveries.push(stream_seq);
            last_stream = stream_seq;
            last_consumer = consumer_seq;
        }
    }
    vec![json!({
        "deliveries": deliveries,
        "fc_after_deliveries": fc_after_deliveries,
        "heartbeats_before_first_fc": heartbeats_before_first_fc,
        "floor_after_response": floor_after_response,
        "info_after_response": info_after_response,
        "fc_after_ack": fc_after_ack,
        "control_after_ack": control_after_ack,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ack_flow_control_eos_flow_control_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-flow-control-eos-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S127 flow-control EOS server");
    let candidate_events = s127_flow_control_eos_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S127 event count");
    let event = &candidate_events[0];
    assert_eq!(event["deliveries"], json!([1, 2, 3]));
    assert_eq!(event["fc_after_deliveries"], json!([3]));
    assert_eq!(event["heartbeats_before_first_fc"], json!(0));
    assert_eq!(event["floor_after_response"], json!([3]));
    assert_eq!(
        event["info_after_response"],
        json!({
            "delivered_stream_seq": 3,
            "delivered_consumer_seq": 3,
            "ack_floor_stream_seq": 3,
            "ack_floor_consumer_seq": 3,
            "num_pending": 0,
            "num_ack_pending": 0,
            "num_redelivered": 0,
        })
    );
    assert_eq!(event["fc_after_ack"], json!(0));
    assert_eq!(event["control_after_ack"], json!("idle_heartbeat"));

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S127");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s127_flow_control_eos_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate ack_policy=flow_control end-of-burst flow control behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S127 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s128_workqueue_flow_control_ack_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s128-workqueue-flow-control-ack")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S128 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S128".to_owned(),
            subjects: vec!["s128.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            retention: async_nats::jetstream::stream::RetentionPolicy::WorkQueue,
            ..Default::default()
        })
        .await
        .expect("official async-nats S128 create workqueue stream");
    let mut subscriber = client
        .subscribe("s128deliver")
        .await
        .expect("official async-nats S128 deliver subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S128 flush");
    let _consumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("WQFC".to_owned()),
            deliver_subject: "s128deliver".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::FlowControl,
            flow_control: true,
            idle_heartbeat: Duration::from_secs(1),
            max_ack_pending: 2,
            ..Default::default()
        })
        .await
        .expect("official async-nats S128 create flow-control ack consumer");
    for index in 1..=5u64 {
        jetstream
            .publish("s128.in", format!("m{index}").into())
            .await
            .expect("official async-nats S128 publish request")
            .await
            .expect("official async-nats S128 publish ack");
    }

    let mut deliveries: Vec<u64> = Vec::new();
    let mut last_consumer = 0u64;
    let mut last_stream = 0u64;
    let mut fc_after_deliveries: Vec<usize> = Vec::new();
    let mut floor_after_response: Vec<u64> = Vec::new();
    let mut stream_messages_after_response: Vec<u64> = Vec::new();
    let mut stream_first_after_response: Vec<u64> = Vec::new();
    let mut stream_last_after_response: Vec<u64> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message =
            match tokio::time::timeout(remaining.min(Duration::from_secs(3)), subscriber.next())
                .await
            {
                Err(_) | Ok(None) => break,
                Ok(Some(message)) => message,
            };
        if message
            .status
            .as_ref()
            .is_some_and(|status| *status == 100u16)
        {
            let Some(reply) = message.reply.clone() else {
                continue;
            };
            fc_after_deliveries.push(deliveries.len());
            let mut headers = async_nats::HeaderMap::new();
            headers.insert("Nats-Last-Consumer", last_consumer.to_string());
            headers.insert("Nats-Last-Stream", last_stream.to_string());
            client
                .publish_with_headers(reply, headers, Bytes::new())
                .await
                .expect("official async-nats S128 publish flow-control response");
            client
                .flush()
                .await
                .expect("official async-nats S128 flow-control response flush");
            let poll_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            let floor = loop {
                let info = s125_consumer_state_summary(&client, "S128", "WQFC").await;
                let floor = info["ack_floor_stream_seq"].as_u64().unwrap_or(0);
                if floor == last_stream || tokio::time::Instant::now() >= poll_deadline {
                    break floor;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            floor_after_response.push(floor);
            let state_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                let info = stream
                    .info()
                    .await
                    .expect("official async-nats S128 stream info after flow-control ack");
                if info.state.messages == 5u64.saturating_sub(last_stream)
                    || tokio::time::Instant::now() >= state_deadline
                {
                    stream_messages_after_response.push(info.state.messages);
                    stream_first_after_response.push(info.state.first_sequence);
                    stream_last_after_response.push(info.state.last_sequence);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if last_stream == 5 && floor == 5 {
                break;
            }
            continue;
        }
        if message.status.is_some() {
            continue;
        }
        if let Some(reply) = message.reply.as_deref() {
            let tokens: Vec<&str> = reply.split('.').collect();
            let stream_seq = tokens
                .get(5)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            let consumer_seq = tokens
                .get(6)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            deliveries.push(stream_seq);
            last_stream = stream_seq;
            last_consumer = consumer_seq;
        }
    }
    let final_info = s125_consumer_state_summary(&client, "S128", "WQFC").await;
    let final_state = stream
        .info()
        .await
        .expect("official async-nats S128 final stream info");
    vec![json!({
        "deliveries": deliveries,
        "fc_after_deliveries": fc_after_deliveries,
        "floor_after_response": floor_after_response,
        "stream_messages_after_response": stream_messages_after_response,
        "stream_first_after_response": stream_first_after_response,
        "stream_last_after_response": stream_last_after_response,
        "final_consumer_info": final_info,
        "final_stream": {
            "messages": final_state.state.messages,
            "first_seq": final_state.state.first_sequence,
            "last_seq": final_state.state.last_sequence,
        },
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workqueue_flow_control_ack_all_removes_messages_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "js-workqueue-flow-control-ack-{}",
            std::process::id()
        ));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S128 workqueue flow-control ack server");
    let candidate_events = s128_workqueue_flow_control_ack_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S128 event count");
    let event = &candidate_events[0];
    assert_eq!(event["deliveries"], json!([1, 2, 3, 4, 5]));
    assert_eq!(event["fc_after_deliveries"], json!([2, 4, 5]));
    assert_eq!(event["floor_after_response"], json!([2, 4, 5]));
    assert_eq!(event["stream_messages_after_response"], json!([3, 1, 0]));
    assert_eq!(event["stream_first_after_response"], json!([3, 5, 6]));
    assert_eq!(event["stream_last_after_response"], json!([5, 5, 5]));
    assert_eq!(
        event["final_consumer_info"],
        json!({
            "delivered_stream_seq": 5,
            "delivered_consumer_seq": 5,
            "ack_floor_stream_seq": 5,
            "ack_floor_consumer_seq": 5,
            "num_pending": 0,
            "num_ack_pending": 0,
            "num_redelivered": 0,
        })
    );
    assert_eq!(
        event["final_stream"],
        json!({
            "messages": 0,
            "first_seq": 6,
            "last_seq": 5,
        })
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S128");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s128_workqueue_flow_control_ack_scenario(reference_tcp_port, reference_monitor_port)
                .await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate workqueue flow-control AckAll behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S128 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s129_consume_and_ack(
    client: &async_nats::Client,
    subscriber: &mut async_nats::Subscriber,
    consumer: &str,
) -> Value {
    let mut deliveries: Vec<u64> = Vec::new();
    let mut last_consumer = 0u64;
    let mut last_stream = 0u64;
    let mut fc_after_deliveries = 0usize;
    let mut floor_after_response = 0u64;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message =
            match tokio::time::timeout(remaining.min(Duration::from_secs(3)), subscriber.next())
                .await
            {
                Err(_) | Ok(None) => break,
                Ok(Some(message)) => message,
            };
        if message
            .status
            .as_ref()
            .is_some_and(|status| *status == 100u16)
        {
            let Some(reply) = message.reply.clone() else {
                continue;
            };
            fc_after_deliveries = deliveries.len();
            let mut headers = async_nats::HeaderMap::new();
            headers.insert("Nats-Last-Consumer", last_consumer.to_string());
            headers.insert("Nats-Last-Stream", last_stream.to_string());
            client
                .publish_with_headers(reply, headers, Bytes::new())
                .await
                .expect("official async-nats S129 publish flow-control response");
            client
                .flush()
                .await
                .expect("official async-nats S129 flow-control response flush");
            let poll_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                let info = s125_consumer_state_summary(client, "S129", consumer).await;
                floor_after_response = info["ack_floor_stream_seq"].as_u64().unwrap_or(0);
                if floor_after_response == last_stream
                    || tokio::time::Instant::now() >= poll_deadline
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            break;
        }
        if message.status.is_some() {
            continue;
        }
        if let Some(reply) = message.reply.as_deref() {
            let tokens: Vec<&str> = reply.split('.').collect();
            let stream_seq = tokens
                .get(5)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            let consumer_seq = tokens
                .get(6)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            deliveries.push(stream_seq);
            last_stream = stream_seq;
            last_consumer = consumer_seq;
        }
    }
    json!({
        "deliveries": deliveries,
        "fc_after_deliveries": fc_after_deliveries,
        "floor_after_response": floor_after_response,
        "last_stream": last_stream,
        "last_consumer": last_consumer,
    })
}

async fn s129_interest_flow_control_ack_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s129-interest-flow-control-ack")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S129 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S129".to_owned(),
            subjects: vec!["s129.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            retention: async_nats::jetstream::stream::RetentionPolicy::Interest,
            ..Default::default()
        })
        .await
        .expect("official async-nats S129 create interest stream");
    let mut subscriber_a = client
        .subscribe("s129deliverA")
        .await
        .expect("official async-nats S129 deliver subscriber A");
    let mut subscriber_b = client
        .subscribe("s129deliverB")
        .await
        .expect("official async-nats S129 deliver subscriber B");
    client
        .flush()
        .await
        .expect("official async-nats S129 flush");
    let _consumer_a = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("CA".to_owned()),
            deliver_subject: "s129deliverA".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::FlowControl,
            flow_control: true,
            idle_heartbeat: Duration::from_secs(1),
            max_ack_pending: 10,
            ..Default::default()
        })
        .await
        .expect("official async-nats S129 create flow-control consumer A");
    let _consumer_b = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("CB".to_owned()),
            deliver_subject: "s129deliverB".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::FlowControl,
            flow_control: true,
            idle_heartbeat: Duration::from_secs(1),
            max_ack_pending: 10,
            ..Default::default()
        })
        .await
        .expect("official async-nats S129 create flow-control consumer B");
    for index in 1..=2u64 {
        jetstream
            .publish("s129.in", format!("m{index}").into())
            .await
            .expect("official async-nats S129 publish request")
            .await
            .expect("official async-nats S129 publish ack");
    }

    let a = s129_consume_and_ack(&client, &mut subscriber_a, "CA").await;
    let state_after_a = stream
        .info()
        .await
        .expect("official async-nats S129 stream info after consumer A ack");
    let stream_after_a_ack = json!({
        "messages": state_after_a.state.messages,
        "first_seq": state_after_a.state.first_sequence,
        "last_seq": state_after_a.state.last_sequence,
    });
    let b = s129_consume_and_ack(&client, &mut subscriber_b, "CB").await;
    let state_after_b = stream
        .info()
        .await
        .expect("official async-nats S129 stream info after consumer B ack");
    let stream_after_b_ack = json!({
        "messages": state_after_b.state.messages,
        "first_seq": state_after_b.state.first_sequence,
        "last_seq": state_after_b.state.last_sequence,
    });
    let final_a = s125_consumer_state_summary(&client, "S129", "CA").await;
    let final_b = s125_consumer_state_summary(&client, "S129", "CB").await;
    vec![json!({
        "a": a,
        "b": b,
        "stream_after_a_ack": stream_after_a_ack,
        "stream_after_b_ack": stream_after_b_ack,
        "final_a": final_a,
        "final_b": final_b,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interest_flow_control_ack_all_removes_messages_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "js-interest-flow-control-ack-{}",
            std::process::id()
        ));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S129 interest flow-control ack server");
    let candidate_events = s129_interest_flow_control_ack_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S129 event count");
    let event = &candidate_events[0];
    for consumer in ["a", "b"] {
        assert_eq!(event[consumer]["deliveries"], json!([1, 2]));
        assert_eq!(event[consumer]["fc_after_deliveries"], json!(2));
        assert_eq!(event[consumer]["floor_after_response"], json!(2));
        assert_eq!(event[consumer]["last_stream"], json!(2));
        assert_eq!(event[consumer]["last_consumer"], json!(2));
    }
    assert_eq!(
        event["stream_after_a_ack"],
        json!({"messages": 2, "first_seq": 1, "last_seq": 2})
    );
    assert_eq!(
        event["stream_after_b_ack"],
        json!({"messages": 0, "first_seq": 3, "last_seq": 2})
    );
    for consumer in ["final_a", "final_b"] {
        assert_eq!(
            event[consumer],
            json!({
                "delivered_stream_seq": 2,
                "delivered_consumer_seq": 2,
                "ack_floor_stream_seq": 2,
                "ack_floor_consumer_seq": 2,
                "num_pending": 0,
                "num_ack_pending": 0,
                "num_redelivered": 0,
            })
        );
    }

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S129");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s129_interest_flow_control_ack_scenario(reference_tcp_port, reference_monitor_port)
                .await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate interest flow-control AckAll behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S129 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s130_flow_control_window_trigger_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s130-flow-control-window-trigger")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S130 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S130".to_owned(),
            subjects: vec!["s130.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S130 create stream");
    let mut subscriber = client
        .subscribe("s130deliver")
        .await
        .expect("official async-nats S130 deliver subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S130 flush");
    let _consumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("WINFC".to_owned()),
            deliver_subject: "s130deliver".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::FlowControl,
            flow_control: true,
            idle_heartbeat: Duration::from_secs(1),
            max_ack_pending: 10,
            ..Default::default()
        })
        .await
        .expect("official async-nats S130 create flow-control ack consumer");
    let payload = vec![b'x'; 450_000];
    for _ in 0..6 {
        jetstream
            .publish("s130.in", payload.clone().into())
            .await
            .expect("official async-nats S130 publish request")
            .await
            .expect("official async-nats S130 publish ack");
    }

    let mut deliveries: Vec<u64> = Vec::new();
    let mut last_consumer = 0u64;
    let mut last_stream = 0u64;
    let mut last_payload_len = 0usize;
    let mut fc_after_deliveries: Vec<usize> = Vec::new();
    let mut floor_after_response: Vec<u64> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message =
            match tokio::time::timeout(remaining.min(Duration::from_secs(3)), subscriber.next())
                .await
            {
                Err(_) | Ok(None) => break,
                Ok(Some(message)) => message,
            };
        if message
            .status
            .as_ref()
            .is_some_and(|status| *status == 100u16)
        {
            let Some(reply) = message.reply.clone() else {
                continue;
            };
            fc_after_deliveries.push(deliveries.len());
            let mut headers = async_nats::HeaderMap::new();
            headers.insert("Nats-Last-Consumer", last_consumer.to_string());
            headers.insert("Nats-Last-Stream", last_stream.to_string());
            client
                .publish_with_headers(reply, headers, Bytes::new())
                .await
                .expect("official async-nats S130 publish flow-control response");
            client
                .flush()
                .await
                .expect("official async-nats S130 flow-control response flush");
            let poll_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            let floor = loop {
                let info = s125_consumer_state_summary(&client, "S130", "WINFC").await;
                let floor = info["ack_floor_stream_seq"].as_u64().unwrap_or(0);
                if floor == last_stream || tokio::time::Instant::now() >= poll_deadline {
                    break floor;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            floor_after_response.push(floor);
            if last_stream == 6 && floor == 6 {
                break;
            }
            continue;
        }
        if message.status.is_some() {
            continue;
        }
        if let Some(reply) = message.reply.as_deref() {
            let tokens: Vec<&str> = reply.split('.').collect();
            let stream_seq = tokens
                .get(5)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            let consumer_seq = tokens
                .get(6)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            deliveries.push(stream_seq);
            last_stream = stream_seq;
            last_consumer = consumer_seq;
            last_payload_len = message.payload.len();
        }
    }
    let final_info = s125_consumer_state_summary(&client, "S130", "WINFC").await;
    vec![json!({
        "deliveries": deliveries,
        "last_payload_len": last_payload_len,
        "fc_after_deliveries": fc_after_deliveries,
        "floor_after_response": floor_after_response,
        "final_info": final_info,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ack_flow_control_window_trigger_and_headers_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-flow-control-window-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S130 flow-control window server");
    let candidate_events = s130_flow_control_window_trigger_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S130 event count");
    let event = &candidate_events[0];
    assert_eq!(event["deliveries"], json!([1, 2, 3, 4, 5, 6]));
    assert_eq!(event["last_payload_len"], json!(450000));
    assert_eq!(event["fc_after_deliveries"], json!([3, 6]));
    assert_eq!(event["floor_after_response"], json!([3, 6]));
    assert_eq!(
        event["final_info"],
        json!({
            "delivered_stream_seq": 6,
            "delivered_consumer_seq": 6,
            "ack_floor_stream_seq": 6,
            "ack_floor_consumer_seq": 6,
            "num_pending": 0,
            "num_ack_pending": 0,
            "num_redelivered": 0,
        })
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S130");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s130_flow_control_window_trigger_scenario(reference_tcp_port, reference_monitor_port)
                .await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate flow-control window-trigger AckAll behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S130 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s131_raw_consumer_request(
    client: &async_nats::Client,
    stream: &str,
    name: &str,
    config: Value,
    action: Option<&str>,
) -> Value {
    let mut payload = json!({"stream_name": stream, "config": config});
    if let Some(action) = action {
        payload["action"] = json!(action);
    }
    let response = client
        .request(
            format!("$JS.API.CONSUMER.CREATE.{stream}.{name}"),
            Bytes::from(payload.to_string()),
        )
        .await
        .expect("official async-nats S131 raw consumer request");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S131 raw consumer response JSON");
    json!({
        "type": value["type"],
        "error": value["error"],
        "error_present": value.get("error").is_some(),
    })
}

async fn s131_workqueue_validation_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s131-workqueue-validation")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S131 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _ = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S131".to_owned(),
            subjects: vec!["s131.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            retention: async_nats::jetstream::stream::RetentionPolicy::WorkQueue,
            ..Default::default()
        })
        .await
        .expect("official async-nats S131 create workqueue stream");
    let _ = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S131F".to_owned(),
            subjects: vec!["s131f.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            retention: async_nats::jetstream::stream::RetentionPolicy::WorkQueue,
            ..Default::default()
        })
        .await
        .expect("official async-nats S131 create filtered workqueue stream");

    let none_push = s131_raw_consumer_request(
        &client,
        "S131",
        "NONEPUSH",
        json!({
            "durable_name": "NONEPUSH",
            "deliver_subject": "s131n",
            "ack_policy": "none",
            "deliver_policy": "all",
        }),
        None,
    )
    .await;
    let all_push = s131_raw_consumer_request(
        &client,
        "S131",
        "ALLPUSH",
        json!({
            "durable_name": "ALLPUSH",
            "deliver_subject": "s131a",
            "ack_policy": "all",
            "deliver_policy": "all",
        }),
        None,
    )
    .await;
    let none_push_maxack = s131_raw_consumer_request(
        &client,
        "S131",
        "NONEMAX",
        json!({
            "durable_name": "NONEMAX",
            "deliver_subject": "s131m",
            "ack_policy": "none",
            "max_ack_pending": 5,
            "deliver_policy": "all",
        }),
        None,
    )
    .await;
    let pull_none = s131_raw_consumer_request(
        &client,
        "S131",
        "PULLNONE",
        json!({
            "durable_name": "PULLNONE",
            "ack_policy": "none",
            "deliver_policy": "all",
        }),
        None,
    )
    .await;
    let deliver_last = s131_raw_consumer_request(
        &client,
        "S131",
        "LAST",
        json!({
            "durable_name": "LAST",
            "deliver_subject": "s131l",
            "ack_policy": "explicit",
            "deliver_policy": "last",
        }),
        None,
    )
    .await;
    let deliver_new = s131_raw_consumer_request(
        &client,
        "S131",
        "NEW",
        json!({
            "durable_name": "NEW",
            "deliver_subject": "s131w",
            "ack_policy": "explicit",
            "deliver_policy": "new",
        }),
        None,
    )
    .await;
    let deliver_by_start = s131_raw_consumer_request(
        &client,
        "S131",
        "START",
        json!({
            "durable_name": "START",
            "deliver_subject": "s131s",
            "ack_policy": "explicit",
            "deliver_policy": "by_start_sequence",
            "opt_start_seq": 1,
        }),
        None,
    )
    .await;
    let base_ok = s131_raw_consumer_request(
        &client,
        "S131",
        "BASE",
        json!({
            "durable_name": "BASE",
            "deliver_subject": "s131ok",
            "ack_policy": "explicit",
            "deliver_policy": "all",
        }),
        None,
    )
    .await;
    let second_unfiltered = s131_raw_consumer_request(
        &client,
        "S131",
        "SECOND",
        json!({
            "durable_name": "SECOND",
            "deliver_subject": "s131b",
            "ack_policy": "explicit",
            "deliver_policy": "all",
        }),
        None,
    )
    .await;
    let filtered_after_unfiltered = s131_raw_consumer_request(
        &client,
        "S131",
        "FILTERED",
        json!({
            "durable_name": "FILTERED",
            "deliver_subject": "s131c",
            "ack_policy": "explicit",
            "deliver_policy": "all",
            "filter_subject": "s131.a",
        }),
        None,
    )
    .await;

    let fa_ok = s131_raw_consumer_request(
        &client,
        "S131F",
        "FA",
        json!({
            "durable_name": "FA",
            "deliver_subject": "s131fda",
            "ack_policy": "explicit",
            "deliver_policy": "all",
            "filter_subject": "s131f.a",
        }),
        None,
    )
    .await;
    let fb_ok = s131_raw_consumer_request(
        &client,
        "S131F",
        "FB",
        json!({
            "durable_name": "FB",
            "deliver_subject": "s131fdb",
            "ack_policy": "explicit",
            "deliver_policy": "all",
            "filter_subject": "s131f.b",
        }),
        None,
    )
    .await;
    let overlap = s131_raw_consumer_request(
        &client,
        "S131F",
        "FOVER",
        json!({
            "durable_name": "FOVER",
            "deliver_subject": "s131fdo",
            "ack_policy": "explicit",
            "deliver_policy": "all",
            "filter_subject": "s131f.>",
        }),
        None,
    )
    .await;
    let unfiltered_after_filtered = s131_raw_consumer_request(
        &client,
        "S131F",
        "FUNFILTERED",
        json!({
            "durable_name": "FUNFILTERED",
            "deliver_subject": "s131fdu",
            "ack_policy": "explicit",
            "deliver_policy": "all",
        }),
        None,
    )
    .await;
    let update_overlap = s131_raw_consumer_request(
        &client,
        "S131F",
        "FA",
        json!({
            "durable_name": "FA",
            "deliver_subject": "s131fda",
            "ack_policy": "explicit",
            "deliver_policy": "all",
            "filter_subject": "s131f.>",
        }),
        Some("update"),
    )
    .await;
    let update_unfiltered = s131_raw_consumer_request(
        &client,
        "S131F",
        "FA",
        json!({
            "durable_name": "FA",
            "deliver_subject": "s131fda",
            "ack_policy": "explicit",
            "deliver_policy": "all",
        }),
        Some("update"),
    )
    .await;
    let update_disjoint = s131_raw_consumer_request(
        &client,
        "S131F",
        "FA",
        json!({
            "durable_name": "FA",
            "deliver_subject": "s131fda",
            "ack_policy": "explicit",
            "deliver_policy": "all",
            "filter_subject": "s131f.c",
        }),
        Some("update"),
    )
    .await;

    vec![json!({
        "none_push": none_push,
        "all_push": all_push,
        "none_push_maxack": none_push_maxack,
        "pull_none": pull_none,
        "deliver_last": deliver_last,
        "deliver_new": deliver_new,
        "deliver_by_start": deliver_by_start,
        "base_ok": base_ok,
        "second_unfiltered": second_unfiltered,
        "filtered_after_unfiltered": filtered_after_unfiltered,
        "fa_ok": fa_ok,
        "fb_ok": fb_ok,
        "overlap": overlap,
        "unfiltered_after_filtered": unfiltered_after_filtered,
        "update_overlap": update_overlap,
        "update_unfiltered": update_unfiltered,
        "update_disjoint": update_disjoint,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workqueue_consumer_validation_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-workqueue-validation-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S131 workqueue validation server");
    let candidate_events = s131_workqueue_validation_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S131 event count");
    let event = &candidate_events[0];
    for (field, err_code, description) in [
        ("none_push", 10098, "workqueue stream requires explicit ack"),
        ("all_push", 10098, "workqueue stream requires explicit ack"),
        (
            "none_push_maxack",
            10082,
            "consumer requires ack policy for max ack pending",
        ),
        (
            "pull_none",
            10084,
            "consumer in pull mode requires explicit ack policy on workqueue stream",
        ),
        (
            "deliver_last",
            10101,
            "consumer must be deliver all on workqueue stream",
        ),
        (
            "deliver_new",
            10101,
            "consumer must be deliver all on workqueue stream",
        ),
        (
            "deliver_by_start",
            10101,
            "consumer must be deliver all on workqueue stream",
        ),
        (
            "second_unfiltered",
            10099,
            "multiple non-filtered consumers not allowed on workqueue stream",
        ),
        (
            "filtered_after_unfiltered",
            10100,
            "filtered consumer not unique on workqueue stream",
        ),
        (
            "overlap",
            10100,
            "filtered consumer not unique on workqueue stream",
        ),
        (
            "unfiltered_after_filtered",
            10099,
            "multiple non-filtered consumers not allowed on workqueue stream",
        ),
        (
            "update_overlap",
            10100,
            "filtered consumer not unique on workqueue stream",
        ),
        (
            "update_unfiltered",
            10099,
            "multiple non-filtered consumers not allowed on workqueue stream",
        ),
    ] {
        assert_eq!(
            event[field]["error"]["code"],
            json!(400),
            "S131 {field} error code"
        );
        assert_eq!(
            event[field]["error"]["err_code"],
            json!(err_code),
            "S131 {field} err_code"
        );
        assert_eq!(
            event[field]["error"]["description"],
            json!(description),
            "S131 {field} description"
        );
        assert_eq!(event[field]["error_present"], json!(true), "S131 {field}");
    }
    for field in ["base_ok", "fa_ok", "fb_ok", "update_disjoint"] {
        assert_eq!(event[field]["error_present"], json!(false), "S131 {field}");
    }

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S131");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s131_workqueue_validation_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate workqueue consumer validation differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S131 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s132_consumer_config_summary(
    client: &async_nats::Client,
    stream: &str,
    consumer: &str,
) -> Value {
    let response = client
        .request(
            format!("$JS.API.CONSUMER.INFO.{stream}.{consumer}"),
            Bytes::new(),
        )
        .await
        .expect("official async-nats S132 consumer info");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S132 consumer info JSON");
    let config = &value["config"];
    json!({
        "ack_policy": config["ack_policy"],
        "ack_wait": config["ack_wait"],
        "backoff": config["backoff"],
        "max_deliver": config["max_deliver"],
        "max_ack_pending": config["max_ack_pending"],
    })
}

async fn s132_backoff_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s132-backoff")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S132 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S132".to_owned(),
            subjects: vec!["s132.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S132 create stream");
    let mut subscriber = client
        .subscribe("s132deliver")
        .await
        .expect("official async-nats S132 deliver subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S132 flush");
    let _consumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("BO".to_owned()),
            deliver_subject: "s132deliver".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            backoff: vec![Duration::from_millis(120), Duration::from_millis(350)],
            max_deliver: 4,
            ..Default::default()
        })
        .await
        .expect("official async-nats S132 create backoff consumer");
    let bo_config = s132_consumer_config_summary(&client, "S132", "BO").await;
    jetstream
        .publish("s132.in", "m1".into())
        .await
        .expect("official async-nats S132 publish request")
        .await
        .expect("official async-nats S132 publish ack");

    let mut delivery_counts: Vec<u64> = Vec::new();
    let mut arrival: Vec<tokio::time::Instant> = Vec::new();
    let mut last_reply: Option<String> = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while delivery_counts.len() < 3 && tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message =
            match tokio::time::timeout(remaining.min(Duration::from_secs(2)), subscriber.next())
                .await
            {
                Err(_) | Ok(None) => break,
                Ok(Some(message)) => message,
            };
        if message.status.is_some() {
            continue;
        }
        let Some(reply) = message.reply.map(|reply| reply.to_string()) else {
            continue;
        };
        let tokens: Vec<&str> = reply.split('.').collect();
        let delivery_count = tokens
            .get(4)
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        delivery_counts.push(delivery_count);
        arrival.push(tokio::time::Instant::now());
        last_reply = Some(reply);
    }
    let second_delay_ok = arrival.len() >= 2
        && arrival[1].saturating_duration_since(arrival[0]) >= Duration::from_millis(100);
    let third_delay_ok = arrival.len() >= 3
        && arrival[2].saturating_duration_since(arrival[1]) >= Duration::from_millis(300);
    if let Some(reply) = last_reply {
        client
            .publish(reply, Bytes::from_static(b"+ACK"))
            .await
            .expect("official async-nats S132 publish ACK");
        client
            .flush()
            .await
            .expect("official async-nats S132 ACK flush");
    }
    let wait_deadline = tokio::time::Instant::now() + Duration::from_millis(700);
    let mut extra_after_ack = 0u64;
    while let Ok(Some(message)) = tokio::time::timeout_at(wait_deadline, subscriber.next()).await {
        if message.status.is_none() {
            extra_after_ack += 1;
        }
    }
    let final_info = s125_consumer_state_summary(&client, "S132", "BO").await;

    let negative = s131_raw_consumer_request(
        &client,
        "S132",
        "NEG",
        json!({
            "durable_name": "NEG",
            "deliver_subject": "s132n",
            "ack_policy": "explicit",
            "backoff": [-1],
        }),
        None,
    )
    .await;
    let short = s131_raw_consumer_request(
        &client,
        "S132",
        "SHORT",
        json!({
            "durable_name": "SHORT",
            "deliver_subject": "s132s",
            "ack_policy": "explicit",
            "max_deliver": 1,
            "backoff": [1_000_000_000u64, 2_000_000_000u64],
        }),
        None,
    )
    .await;
    let equal = s131_raw_consumer_request(
        &client,
        "S132",
        "EQUAL",
        json!({
            "durable_name": "EQUAL",
            "deliver_subject": "s132e",
            "ack_policy": "explicit",
            "max_deliver": 2,
            "backoff": [1_000_000_000u64, 2_000_000_000u64],
        }),
        None,
    )
    .await;
    let override_ok = s131_raw_consumer_request(
        &client,
        "S132",
        "OVERRIDE",
        json!({
            "durable_name": "OVERRIDE",
            "deliver_subject": "s132o",
            "ack_policy": "explicit",
            "ack_wait": 30_000_000_000u64,
            "backoff": [500_000_000u64, 1_000_000_000u64],
        }),
        None,
    )
    .await;
    let override_config = s132_consumer_config_summary(&client, "S132", "OVERRIDE").await;
    vec![json!({
        "bo_config": bo_config,
        "delivery_counts": delivery_counts,
        "second_delay_ok": second_delay_ok,
        "third_delay_ok": third_delay_ok,
        "extra_after_ack": extra_after_ack,
        "final_info": final_info,
        "negative": negative,
        "short": short,
        "equal": equal,
        "override_ok": override_ok,
        "override_config": override_config,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_backoff_delays_and_validation_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-backoff-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S132 backoff server");
    let candidate_events = s132_backoff_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S132 event count");
    let event = &candidate_events[0];
    assert_eq!(
        event["bo_config"],
        json!({
            "ack_policy": "explicit",
            "ack_wait": 120_000_000u64,
            "backoff": [120_000_000u64, 350_000_000u64],
            "max_deliver": 4,
            "max_ack_pending": 1000,
        })
    );
    assert_eq!(event["delivery_counts"], json!([1, 2, 3]));
    assert_eq!(event["second_delay_ok"], json!(true));
    assert_eq!(event["third_delay_ok"], json!(true));
    assert_eq!(event["extra_after_ack"], json!(0));
    assert_eq!(
        event["final_info"],
        json!({
            "delivered_stream_seq": 1,
            "delivered_consumer_seq": 3,
            "ack_floor_stream_seq": 1,
            "ack_floor_consumer_seq": 3,
            "num_pending": 0,
            "num_ack_pending": 0,
            "num_redelivered": 0,
        })
    );
    assert_eq!(event["negative"]["error"]["err_code"], json!(10184));
    assert_eq!(
        event["negative"]["error"]["description"],
        json!("consumer backoff needs to be positive")
    );
    assert_eq!(event["short"]["error"]["err_code"], json!(10116));
    assert_eq!(
        event["short"]["error"]["description"],
        json!("max deliver is required to be > length of backoff values")
    );
    assert_eq!(event["equal"]["error_present"], json!(false));
    assert_eq!(event["override_ok"]["error_present"], json!(false));
    assert_eq!(
        event["override_config"],
        json!({
            "ack_policy": "explicit",
            "ack_wait": 500_000_000u64,
            "backoff": [500_000_000u64, 1_000_000_000u64],
            "max_deliver": -1,
            "max_ack_pending": 1000,
        })
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S132");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events = s132_backoff_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate consumer backoff behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S132 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s133_pull_one(
    consumer: &async_nats::jetstream::consumer::PullConsumer,
) -> (i64, tokio::time::Instant, async_nats::jetstream::Message) {
    let mut messages = consumer
        .fetch()
        .max_messages(1)
        .expires(Duration::from_secs(3))
        .messages()
        .await
        .expect("official async-nats S133 fetch stream");
    let message = tokio::time::timeout(Duration::from_secs(4), messages.next())
        .await
        .expect("official async-nats S133 fetch timeout")
        .expect("official async-nats S133 fetch ended")
        .expect("official async-nats S133 fetch delivered");
    let delivered = message
        .info()
        .expect("official async-nats S133 message info")
        .delivered;
    (delivered, tokio::time::Instant::now(), message)
}

async fn s133_pull_backoff_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s133-pull-backoff")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S133 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S133".to_owned(),
            subjects: vec!["s133.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S133 create stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("PBO".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            backoff: vec![
                Duration::from_millis(120),
                Duration::from_millis(250),
                Duration::from_millis(400),
            ],
            ..Default::default()
        })
        .await
        .expect("official async-nats S133 create pull backoff consumer");
    let pbo_config = s132_consumer_config_summary(&client, "S133", "PBO").await;
    jetstream
        .publish("s133.in", "m1".into())
        .await
        .expect("official async-nats S133 publish request")
        .await
        .expect("official async-nats S133 publish ack");

    let mut delivery_counts: Vec<i64> = Vec::new();
    let mut arrival: Vec<tokio::time::Instant> = Vec::new();
    let mut last_message = None;
    for _ in 0..5 {
        let (delivered, at, message) = s133_pull_one(&consumer).await;
        delivery_counts.push(delivered);
        arrival.push(at);
        last_message = Some(message);
    }
    let second_delay_ok = arrival.len() >= 2
        && arrival[1].saturating_duration_since(arrival[0]) >= Duration::from_millis(100);
    let third_delay_ok = arrival.len() >= 3
        && arrival[2].saturating_duration_since(arrival[1]) >= Duration::from_millis(230);
    let fourth_delay_ok = arrival.len() >= 4
        && arrival[3].saturating_duration_since(arrival[2]) >= Duration::from_millis(380);
    let fifth_delay_ok = arrival.len() >= 5
        && arrival[4].saturating_duration_since(arrival[3]) >= Duration::from_millis(380);
    if let Some(message) = last_message {
        message
            .ack()
            .await
            .expect("official async-nats S133 ack final delivery");
        client
            .flush()
            .await
            .expect("official async-nats S133 ack flush");
    }
    let final_pbo = s125_consumer_state_summary(&client, "S133", "PBO").await;

    let upd_create = s131_raw_consumer_request(
        &client,
        "S133",
        "UPD",
        json!({
            "durable_name": "UPD",
            "deliver_subject": "s133u",
            "ack_policy": "explicit",
            "backoff": [1_000_000_000u64, 2_000_000_000u64],
            "max_deliver": 2,
        }),
        None,
    )
    .await;
    let upd_short = s131_raw_consumer_request(
        &client,
        "S133",
        "UPD",
        json!({
            "durable_name": "UPD",
            "deliver_subject": "s133u",
            "ack_policy": "explicit",
            "backoff": [1_000_000_000u64, 2_000_000_000u64],
            "max_deliver": 1,
        }),
        Some("update"),
    )
    .await;
    let upd_long = s131_raw_consumer_request(
        &client,
        "S133",
        "UPD",
        json!({
            "durable_name": "UPD",
            "deliver_subject": "s133u",
            "ack_policy": "explicit",
            "backoff": [1_000_000_000u64, 2_000_000_000u64, 3_000_000_000u64],
            "max_deliver": 2,
        }),
        Some("update"),
    )
    .await;
    let upd_negative = s131_raw_consumer_request(
        &client,
        "S133",
        "UPD",
        json!({
            "durable_name": "UPD",
            "deliver_subject": "s133u",
            "ack_policy": "explicit",
            "backoff": [-1],
            "max_deliver": 3,
        }),
        Some("update"),
    )
    .await;
    let upd_valid = s131_raw_consumer_request(
        &client,
        "S133",
        "UPD",
        json!({
            "durable_name": "UPD",
            "deliver_subject": "s133u",
            "ack_policy": "explicit",
            "backoff": [90_000_000u64, 180_000_000u64, 270_000_000u64],
            "max_deliver": 3,
        }),
        Some("update"),
    )
    .await;
    let upd_config_valid = s132_consumer_config_summary(&client, "S133", "UPD").await;
    let upd_clear = s131_raw_consumer_request(
        &client,
        "S133",
        "UPD",
        json!({
            "durable_name": "UPD",
            "deliver_subject": "s133u",
            "ack_policy": "explicit",
            "max_deliver": 3,
        }),
        Some("update"),
    )
    .await;
    let upd_config_clear = s132_consumer_config_summary(&client, "S133", "UPD").await;
    vec![json!({
        "pbo_config": pbo_config,
        "delivery_counts": delivery_counts,
        "second_delay_ok": second_delay_ok,
        "third_delay_ok": third_delay_ok,
        "fourth_delay_ok": fourth_delay_ok,
        "fifth_delay_ok": fifth_delay_ok,
        "final_pbo": final_pbo,
        "upd_create": upd_create,
        "upd_short": upd_short,
        "upd_long": upd_long,
        "upd_negative": upd_negative,
        "upd_valid": upd_valid,
        "upd_config_valid": upd_config_valid,
        "upd_clear": upd_clear,
        "upd_config_clear": upd_config_clear,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_backoff_schedule_and_update_validation_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-pull-backoff-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S133 pull backoff server");
    let candidate_events = s133_pull_backoff_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S133 event count");
    let event = &candidate_events[0];
    assert_eq!(
        event["pbo_config"],
        json!({
            "ack_policy": "explicit",
            "ack_wait": 120_000_000u64,
            "backoff": [120_000_000u64, 250_000_000u64, 400_000_000u64],
            "max_deliver": -1,
            "max_ack_pending": 1000,
        })
    );
    assert_eq!(event["delivery_counts"], json!([1, 2, 3, 4, 5]));
    for field in [
        "second_delay_ok",
        "third_delay_ok",
        "fourth_delay_ok",
        "fifth_delay_ok",
    ] {
        assert_eq!(event[field], json!(true), "S133 {field}");
    }
    assert_eq!(
        event["final_pbo"],
        json!({
            "delivered_stream_seq": 1,
            "delivered_consumer_seq": 5,
            "ack_floor_stream_seq": 1,
            "ack_floor_consumer_seq": 5,
            "num_pending": 0,
            "num_ack_pending": 0,
            "num_redelivered": 0,
        })
    );
    assert_eq!(event["upd_create"]["error_present"], json!(false));
    for (field, err_code, description) in [
        (
            "upd_short",
            10116,
            "max deliver is required to be > length of backoff values",
        ),
        (
            "upd_long",
            10116,
            "max deliver is required to be > length of backoff values",
        ),
        (
            "upd_negative",
            10184,
            "consumer backoff needs to be positive",
        ),
    ] {
        assert_eq!(
            event[field]["error"]["err_code"],
            json!(err_code),
            "S133 {field}"
        );
        assert_eq!(
            event[field]["error"]["description"],
            json!(description),
            "S133 {field}"
        );
    }
    assert_eq!(event["upd_valid"]["error_present"], json!(false));
    assert_eq!(
        event["upd_config_valid"],
        json!({
            "ack_policy": "explicit",
            "ack_wait": 90_000_000u64,
            "backoff": [90_000_000u64, 180_000_000u64, 270_000_000u64],
            "max_deliver": 3,
            "max_ack_pending": 1000,
        })
    );
    assert_eq!(event["upd_clear"]["error_present"], json!(false));
    assert_eq!(
        event["upd_config_clear"],
        json!({
            "ack_policy": "explicit",
            "ack_wait": 30_000_000_000u64,
            "backoff": null,
            "max_deliver": 3,
            "max_ack_pending": 1000,
        })
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S133");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s133_pull_backoff_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate pull backoff behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S133 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s134_next_delivery(
    subscriber: &mut async_nats::Subscriber,
    timeout: Duration,
) -> Option<(u64, tokio::time::Instant, Option<String>)> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return None;
        }
        let message = match tokio::time::timeout(remaining, subscriber.next()).await {
            Err(_) | Ok(None) => return None,
            Ok(Some(message)) => message,
        };
        if message.status.is_some() {
            continue;
        }
        let reply = message.reply.map(|reply| reply.to_string());
        let delivery_count = reply
            .as_deref()
            .and_then(|reply| reply.split('.').nth(4))
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        return Some((delivery_count, tokio::time::Instant::now(), reply));
    }
}

async fn s134_backoff_exhaustion_nak_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s134-backoff-exhaustion-nak")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S134 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S134".to_owned(),
            subjects: vec!["s134.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S134 create stream");
    let mut exh_subscriber = client
        .subscribe("s134exh")
        .await
        .expect("official async-nats S134 exh subscriber");
    let mut nak_subscriber = client
        .subscribe("s134nak")
        .await
        .expect("official async-nats S134 nak subscriber");
    client
        .flush()
        .await
        .expect("official async-nats S134 flush");
    let _exh = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("EXH".to_owned()),
            deliver_subject: "s134exh".to_owned(),
            filter_subject: "s134.exh".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            backoff: vec![Duration::from_millis(120), Duration::from_millis(200)],
            max_deliver: 3,
            ..Default::default()
        })
        .await
        .expect("official async-nats S134 create exhaustion consumer");
    let _nak = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("NAKBK".to_owned()),
            deliver_subject: "s134nak".to_owned(),
            filter_subject: "s134.nak".to_owned(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            backoff: vec![Duration::from_millis(500), Duration::from_millis(900)],
            ..Default::default()
        })
        .await
        .expect("official async-nats S134 create NAK backoff consumer");

    jetstream
        .publish("s134.exh", "m1".into())
        .await
        .expect("official async-nats S134 publish exh request")
        .await
        .expect("official async-nats S134 publish exh ack");
    let mut exh_deliveries: Vec<u64> = Vec::new();
    let mut exh_arrival: Vec<tokio::time::Instant> = Vec::new();
    while exh_deliveries.len() < 3 {
        let Some((delivery_count, at, _)) =
            s134_next_delivery(&mut exh_subscriber, Duration::from_secs(3)).await
        else {
            break;
        };
        exh_deliveries.push(delivery_count);
        exh_arrival.push(at);
    }
    let second_delay_ok = exh_arrival.len() >= 2
        && exh_arrival[1].saturating_duration_since(exh_arrival[0]) >= Duration::from_millis(100);
    let third_delay_ok = exh_arrival.len() >= 3
        && exh_arrival[2].saturating_duration_since(exh_arrival[1]) >= Duration::from_millis(180);
    let mut exh_extra = 0u64;
    while s134_next_delivery(&mut exh_subscriber, Duration::from_millis(600))
        .await
        .is_some()
    {
        exh_extra += 1;
    }

    jetstream
        .publish("s134.nak", "m2".into())
        .await
        .expect("official async-nats S134 publish nak request")
        .await
        .expect("official async-nats S134 publish nak ack");
    let mut nak_deliveries: Vec<u64> = Vec::new();
    let Some((first_count, first_at, Some(first_reply))) =
        s134_next_delivery(&mut nak_subscriber, Duration::from_secs(3)).await
    else {
        panic!("S134 NAK first delivery missing");
    };
    nak_deliveries.push(first_count);
    client
        .publish(
            first_reply,
            Bytes::from_static(br#"-NAK {"delay":100000000}"#),
        )
        .await
        .expect("official async-nats S134 publish delayed NAK");
    client
        .flush()
        .await
        .expect("official async-nats S134 NAK flush");
    let Some((second_count, second_at, _)) =
        s134_next_delivery(&mut nak_subscriber, Duration::from_secs(3)).await
    else {
        panic!("S134 NAK redelivery missing");
    };
    nak_deliveries.push(second_count);
    let nak_first_ok = second_at.saturating_duration_since(first_at) >= Duration::from_millis(70);
    let Some((third_count, third_at, Some(third_reply))) =
        s134_next_delivery(&mut nak_subscriber, Duration::from_secs(4)).await
    else {
        panic!("S134 NAK third delivery missing");
    };
    nak_deliveries.push(third_count);
    let nak_second_ok = third_at.saturating_duration_since(second_at) >= Duration::from_millis(800);
    client
        .publish(third_reply, Bytes::from_static(b"+ACK"))
        .await
        .expect("official async-nats S134 publish NAK ACK");
    client
        .flush()
        .await
        .expect("official async-nats S134 NAK ACK flush");
    let final_nak = s125_consumer_state_summary(&client, "S134", "NAKBK").await;
    vec![json!({
        "exh_deliveries": exh_deliveries,
        "exh_second_delay_ok": second_delay_ok,
        "exh_third_delay_ok": third_delay_ok,
        "exh_extra_after_exhaust": exh_extra,
        "nak_deliveries": nak_deliveries,
        "nak_first_ok": nak_first_ok,
        "nak_second_ok": nak_second_ok,
        "final_nak": final_nak,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backoff_exhaustion_and_delayed_nak_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-backoff-exhaustion-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S134 backoff exhaustion server");
    let candidate_events = s134_backoff_exhaustion_nak_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S134 event count");
    let event = &candidate_events[0];
    assert_eq!(event["exh_deliveries"], json!([1, 2, 3]));
    assert_eq!(event["exh_second_delay_ok"], json!(true));
    assert_eq!(event["exh_third_delay_ok"], json!(true));
    assert_eq!(event["exh_extra_after_exhaust"], json!(0));
    assert_eq!(event["nak_deliveries"], json!([1, 2, 3]));
    assert_eq!(event["nak_first_ok"], json!(true));
    assert_eq!(event["nak_second_ok"], json!(true));
    assert_eq!(
        event["final_nak"],
        json!({
            "delivered_stream_seq": 2,
            "delivered_consumer_seq": 3,
            "ack_floor_stream_seq": 2,
            "ack_floor_consumer_seq": 3,
            "num_pending": 0,
            "num_ack_pending": 0,
            "num_redelivered": 0,
        })
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S134");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s134_backoff_exhaustion_nak_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate backoff exhaustion/delayed NAK behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S134 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s135_raw_consumer_request(
    client: &async_nats::Client,
    stream: &str,
    name: &str,
    config: Value,
    action: Option<&str>,
    pedantic: bool,
) -> Value {
    let mut payload = json!({"stream_name": stream, "config": config});
    if let Some(action) = action {
        payload["action"] = json!(action);
    }
    if pedantic {
        payload["pedantic"] = json!(true);
    }
    let response = client
        .request(
            format!("$JS.API.CONSUMER.CREATE.{stream}.{name}"),
            Bytes::from(payload.to_string()),
        )
        .await
        .expect("official async-nats S135 raw consumer request");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S135 raw consumer response JSON");
    json!({
        "type": value["type"],
        "error": value["error"],
        "error_present": value.get("error").is_some(),
    })
}

async fn s135_pedantic_backoff_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s135-pedantic-backoff")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S135 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _ = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S135".to_owned(),
            subjects: vec!["s135.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S135 create stream");

    let create_mismatch_default_ack = s135_raw_consumer_request(
        &client,
        "S135",
        "PDN",
        json!({
            "durable_name": "PDN",
            "deliver_subject": "s135p",
            "ack_policy": "explicit",
            "backoff": [120_000_000u64, 250_000_000u64],
        }),
        None,
        true,
    )
    .await;
    let create_mismatch_explicit_ack = s135_raw_consumer_request(
        &client,
        "S135",
        "PDN",
        json!({
            "durable_name": "PDN",
            "deliver_subject": "s135p",
            "ack_policy": "explicit",
            "ack_wait": 200_000_000u64,
            "backoff": [120_000_000u64, 250_000_000u64],
        }),
        None,
        true,
    )
    .await;
    let create_matching = s135_raw_consumer_request(
        &client,
        "S135",
        "PDN",
        json!({
            "durable_name": "PDN",
            "deliver_subject": "s135p",
            "ack_policy": "explicit",
            "ack_wait": 120_000_000u64,
            "backoff": [120_000_000u64, 250_000_000u64],
        }),
        None,
        true,
    )
    .await;
    let pdn_after_create = s132_consumer_config_summary(&client, "S135", "PDN").await;

    let create_default_match = s135_raw_consumer_request(
        &client,
        "S135",
        "PD30",
        json!({
            "durable_name": "PD30",
            "deliver_subject": "s135q",
            "ack_policy": "explicit",
            "backoff": [30_000_000_000u64, 60_000_000_000u64],
        }),
        None,
        true,
    )
    .await;
    let pd30_after_create = s132_consumer_config_summary(&client, "S135", "PD30").await;

    let create_nonpedantic_override = s135_raw_consumer_request(
        &client,
        "S135",
        "NPD",
        json!({
            "durable_name": "NPD",
            "deliver_subject": "s135r",
            "ack_policy": "explicit",
            "ack_wait": 30_000_000_000u64,
            "backoff": [120_000_000u64, 250_000_000u64],
        }),
        None,
        false,
    )
    .await;
    let npd_after_create = s132_consumer_config_summary(&client, "S135", "NPD").await;

    let update_mismatch = s135_raw_consumer_request(
        &client,
        "S135",
        "PDN",
        json!({
            "durable_name": "PDN",
            "deliver_subject": "s135p",
            "ack_policy": "explicit",
            "ack_wait": 250_000_000u64,
            "backoff": [120_000_000u64, 250_000_000u64],
        }),
        Some("update"),
        true,
    )
    .await;
    let update_matching = s135_raw_consumer_request(
        &client,
        "S135",
        "PDN",
        json!({
            "durable_name": "PDN",
            "deliver_subject": "s135p",
            "ack_policy": "explicit",
            "ack_wait": 250_000_000u64,
            "backoff": [250_000_000u64, 500_000_000u64],
        }),
        Some("update"),
        true,
    )
    .await;
    let pdn_after_update_matching = s132_consumer_config_summary(&client, "S135", "PDN").await;
    let update_no_backoff = s135_raw_consumer_request(
        &client,
        "S135",
        "PDN",
        json!({
            "durable_name": "PDN",
            "deliver_subject": "s135p",
            "ack_policy": "explicit",
            "ack_wait": 400_000_000u64,
        }),
        Some("update"),
        true,
    )
    .await;
    let pdn_after_update_no_backoff = s132_consumer_config_summary(&client, "S135", "PDN").await;
    let update_nonpedantic_override = s135_raw_consumer_request(
        &client,
        "S135",
        "PDN",
        json!({
            "durable_name": "PDN",
            "deliver_subject": "s135p",
            "ack_policy": "explicit",
            "ack_wait": 30_000_000_000u64,
            "backoff": [120_000_000u64, 250_000_000u64],
        }),
        Some("update"),
        false,
    )
    .await;
    let pdn_after_update_nonpedantic = s132_consumer_config_summary(&client, "S135", "PDN").await;

    vec![json!({
        "create_mismatch_default_ack": create_mismatch_default_ack,
        "create_mismatch_explicit_ack": create_mismatch_explicit_ack,
        "create_matching": create_matching,
        "pdn_after_create": pdn_after_create,
        "create_default_match": create_default_match,
        "pd30_after_create": pd30_after_create,
        "create_nonpedantic_override": create_nonpedantic_override,
        "npd_after_create": npd_after_create,
        "update_mismatch": update_mismatch,
        "update_matching": update_matching,
        "pdn_after_update_matching": pdn_after_update_matching,
        "update_no_backoff": update_no_backoff,
        "pdn_after_update_no_backoff": pdn_after_update_no_backoff,
        "update_nonpedantic_override": update_nonpedantic_override,
        "pdn_after_update_nonpedantic": pdn_after_update_nonpedantic,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pedantic_backoff_ack_wait_validation_matches_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-pedantic-backoff-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S135 pedantic backoff server");
    let candidate_events = s135_pedantic_backoff_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S135 event count");
    let event = &candidate_events[0];
    for key in [
        "create_mismatch_default_ack",
        "create_mismatch_explicit_ack",
        "update_mismatch",
    ] {
        assert_eq!(
            event[key]["type"],
            json!("io.nats.jetstream.api.v1.consumer_create_response"),
            "{key} type"
        );
        assert_eq!(event[key]["error_present"], json!(true), "{key} error");
        assert_eq!(event[key]["error"]["code"], json!(400), "{key} error code");
        assert_eq!(
            event[key]["error"]["err_code"],
            json!(10157),
            "{key} err_code"
        );
        assert_eq!(
            event[key]["error"]["description"],
            json!("pedantic mode: first backoff value has to equal batch AckWait"),
            "{key} description"
        );
    }
    for key in [
        "create_matching",
        "create_default_match",
        "create_nonpedantic_override",
        "update_matching",
        "update_no_backoff",
        "update_nonpedantic_override",
    ] {
        assert_eq!(
            event[key]["error_present"],
            json!(false),
            "{key} should succeed"
        );
    }
    assert_eq!(
        event["pdn_after_create"],
        json!({
            "ack_policy": "explicit",
            "ack_wait": 120_000_000u64,
            "backoff": [120_000_000u64, 250_000_000u64],
            "max_deliver": -1,
            "max_ack_pending": 1000,
        })
    );
    assert_eq!(
        event["pd30_after_create"],
        json!({
            "ack_policy": "explicit",
            "ack_wait": 30_000_000_000u64,
            "backoff": [30_000_000_000u64, 60_000_000_000u64],
            "max_deliver": -1,
            "max_ack_pending": 1000,
        })
    );
    assert_eq!(
        event["npd_after_create"],
        json!({
            "ack_policy": "explicit",
            "ack_wait": 120_000_000u64,
            "backoff": [120_000_000u64, 250_000_000u64],
            "max_deliver": -1,
            "max_ack_pending": 1000,
        })
    );
    assert_eq!(
        event["pdn_after_update_matching"],
        json!({
            "ack_policy": "explicit",
            "ack_wait": 250_000_000u64,
            "backoff": [250_000_000u64, 500_000_000u64],
            "max_deliver": -1,
            "max_ack_pending": 1000,
        })
    );
    assert_eq!(
        event["pdn_after_update_no_backoff"],
        json!({
            "ack_policy": "explicit",
            "ack_wait": 400_000_000u64,
            "backoff": null,
            "max_deliver": -1,
            "max_ack_pending": 1000,
        })
    );
    assert_eq!(
        event["pdn_after_update_nonpedantic"],
        json!({
            "ack_policy": "explicit",
            "ack_wait": 120_000_000u64,
            "backoff": [120_000_000u64, 250_000_000u64],
            "max_deliver": -1,
            "max_ack_pending": 1000,
        })
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S135");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s135_pedantic_backoff_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate pedantic backoff AckWait validation differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S135 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s136_consumer_config_summary(
    client: &async_nats::Client,
    stream: &str,
    consumer: &str,
) -> Value {
    let response = client
        .request(
            format!("$JS.API.CONSUMER.INFO.{stream}.{consumer}"),
            Bytes::new(),
        )
        .await
        .expect("official async-nats S136 consumer info");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S136 consumer info JSON");
    let config = &value["config"];
    json!({
        "ack_policy": config["ack_policy"],
        "deliver_subject": config["deliver_subject"],
        "max_deliver": config["max_deliver"],
        "max_waiting": config["max_waiting"],
        "max_ack_pending": config["max_ack_pending"],
        "max_batch": config["max_batch"],
        "max_expires": config["max_expires"],
        "max_bytes": config["max_bytes"],
        "idle_heartbeat": config["idle_heartbeat"],
        "inactive_threshold": config["inactive_threshold"],
        "priority_timeout": config["priority_timeout"],
    })
}

async fn s136_field_case(
    client: &async_nats::Client,
    name: &str,
    deliver_subject: Option<&str>,
    field: &str,
    value: i64,
) -> (Value, Value, Value) {
    let mut config = json!({
        "durable_name": name,
        "ack_policy": "explicit",
    });
    if let Some(subject) = deliver_subject {
        config["deliver_subject"] = json!(subject);
    }
    config
        .as_object_mut()
        .expect("S136 config object")
        .insert(field.to_owned(), json!(value));
    let pedantic =
        s135_raw_consumer_request(client, "S136", name, config.clone(), None, true).await;
    let normalized = s135_raw_consumer_request(client, "S136", name, config, None, false).await;
    let info = s136_consumer_config_summary(client, "S136", name).await;
    (pedantic, normalized, info)
}

async fn s136_consumer_field_normalization_scenario(
    tcp_port: u16,
    monitor_port: u16,
) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s136-consumer-field-normalization")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S136 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _ = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S136".to_owned(),
            subjects: vec!["s136.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S136 create stream");

    let (md_pedantic, md_normal, md_info) =
        s136_field_case(&client, "MD", Some("s136md"), "max_deliver", -2).await;
    let (mw_pedantic, mw_normal, mw_info) =
        s136_field_case(&client, "MW", Some("s136mw"), "max_waiting", -1).await;
    let (mwp_pedantic, mwp_normal, mwp_info) =
        s136_field_case(&client, "MWP", None, "max_waiting", -1).await;
    let (map_pedantic, map_normal, map_info) =
        s136_field_case(&client, "MAP", Some("s136map"), "max_ack_pending", -2).await;
    let (mb_pedantic, mb_normal, mb_info) =
        s136_field_case(&client, "MB", None, "max_batch", -1).await;
    let (me_pedantic, me_normal, me_info) =
        s136_field_case(&client, "ME", None, "max_expires", -1).await;
    let (mby_pedantic, mby_normal, mby_info) =
        s136_field_case(&client, "MBY", None, "max_bytes", -1).await;
    let (hb_pedantic, hb_normal, hb_info) =
        s136_field_case(&client, "HB", Some("s136hb"), "idle_heartbeat", -1).await;
    let (it_pedantic, it_normal, it_info) =
        s136_field_case(&client, "IT", Some("s136it"), "inactive_threshold", -1).await;
    let (pt_pedantic, pt_normal, pt_info) =
        s136_field_case(&client, "PT", Some("s136pt"), "priority_timeout", -1).await;
    let zero_create = s135_raw_consumer_request(
        &client,
        "S136",
        "ZERO",
        json!({
            "durable_name": "ZERO",
            "deliver_subject": "s136zero",
            "ack_policy": "explicit",
            "max_batch": 0,
            "max_expires": 0,
            "max_bytes": 0,
            "idle_heartbeat": 0,
            "inactive_threshold": 0,
            "priority_timeout": 0,
        }),
        None,
        false,
    )
    .await;
    let zero_info = s136_consumer_config_summary(&client, "S136", "ZERO").await;

    vec![json!({
        "md_pedantic": md_pedantic,
        "md_normal": md_normal,
        "md_info": md_info,
        "mw_pedantic": mw_pedantic,
        "mw_normal": mw_normal,
        "mw_info": mw_info,
        "mwp_pedantic": mwp_pedantic,
        "mwp_normal": mwp_normal,
        "mwp_info": mwp_info,
        "map_pedantic": map_pedantic,
        "map_normal": map_normal,
        "map_info": map_info,
        "mb_pedantic": mb_pedantic,
        "mb_normal": mb_normal,
        "mb_info": mb_info,
        "me_pedantic": me_pedantic,
        "me_normal": me_normal,
        "me_info": me_info,
        "mby_pedantic": mby_pedantic,
        "mby_normal": mby_normal,
        "mby_info": mby_info,
        "hb_pedantic": hb_pedantic,
        "hb_normal": hb_normal,
        "hb_info": hb_info,
        "it_pedantic": it_pedantic,
        "it_normal": it_normal,
        "it_info": it_info,
        "pt_pedantic": pt_pedantic,
        "pt_normal": pt_normal,
        "pt_info": pt_info,
        "zero_create": zero_create,
        "zero_info": zero_info,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_field_negative_pedantic_and_normalization_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-consumer-field-norm-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S136 consumer field normalization server");
    let candidate_events = s136_consumer_field_normalization_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S136 event count");
    let event = &candidate_events[0];
    for (key, message) in [
        (
            "md_pedantic",
            "pedantic mode: max_deliver must be set to -1",
        ),
        (
            "mw_pedantic",
            "pedantic mode: max_waiting must not be negative",
        ),
        (
            "mwp_pedantic",
            "pedantic mode: max_waiting must not be negative",
        ),
        (
            "map_pedantic",
            "pedantic mode: max_ack_pending must be set to -1",
        ),
        (
            "mb_pedantic",
            "pedantic mode: max_batch must not be negative",
        ),
        (
            "me_pedantic",
            "pedantic mode: max_expires must not be negative",
        ),
        (
            "mby_pedantic",
            "pedantic mode: max_bytes must not be negative",
        ),
        (
            "hb_pedantic",
            "pedantic mode: idle_heartbeat must not be negative",
        ),
        (
            "it_pedantic",
            "pedantic mode: inactive_threshold must not be negative",
        ),
        (
            "pt_pedantic",
            "pedantic mode: priority_timeout must not be negative",
        ),
    ] {
        assert_eq!(
            event[key]["type"],
            json!("io.nats.jetstream.api.v1.consumer_create_response"),
            "{key} type"
        );
        assert_eq!(event[key]["error_present"], json!(true), "{key} error");
        assert_eq!(event[key]["error"]["code"], json!(400), "{key} code");
        assert_eq!(
            event[key]["error"]["err_code"],
            json!(10157),
            "{key} err_code"
        );
        assert_eq!(
            event[key]["error"]["description"],
            json!(message),
            "{key} description"
        );
    }
    for key in [
        "md_normal",
        "mw_normal",
        "mwp_normal",
        "map_normal",
        "mb_normal",
        "me_normal",
        "mby_normal",
        "hb_normal",
        "it_normal",
        "pt_normal",
        "zero_create",
    ] {
        assert_eq!(
            event[key]["error_present"],
            json!(false),
            "{key} should succeed"
        );
    }
    assert_eq!(event["md_info"]["max_deliver"], json!(-1));
    assert_eq!(event["md_info"]["max_waiting"], Value::Null);
    assert_eq!(event["md_info"]["max_ack_pending"], json!(1000));
    assert_eq!(event["mw_info"]["max_waiting"], Value::Null);
    assert_eq!(event["mwp_info"]["max_waiting"], json!(512));
    assert_eq!(event["mwp_info"]["deliver_subject"], Value::Null);
    assert_eq!(event["map_info"]["max_ack_pending"], json!(-1));
    for key in [
        "md_info",
        "mw_info",
        "mwp_info",
        "map_info",
        "mb_info",
        "me_info",
        "mby_info",
        "hb_info",
        "it_info",
        "pt_info",
        "zero_info",
    ] {
        for field in [
            "max_batch",
            "max_expires",
            "max_bytes",
            "idle_heartbeat",
            "inactive_threshold",
            "priority_timeout",
        ] {
            assert_eq!(
                event[key][field],
                Value::Null,
                "{key}.{field} should be omitted"
            );
        }
    }
    for key in ["mb_info", "me_info", "mby_info"] {
        assert_eq!(event[key]["max_waiting"], json!(512), "{key} pull default");
        assert_eq!(
            event[key]["max_ack_pending"],
            json!(1000),
            "{key} ack pending default"
        );
    }

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S136");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s136_consumer_field_normalization_scenario(reference_tcp_port, reference_monitor_port)
                .await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate consumer field pedantic/normalization behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S136 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s137_raw_pull_request(
    client: &async_nats::Client,
    stream: &str,
    consumer: &str,
    payload: &str,
) -> Value {
    let response = client
        .request(
            format!("$JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer}"),
            Bytes::from(payload.to_owned()),
        )
        .await
        .expect("official async-nats S137 pull request");
    json!({
        "status": response.status.map(|status| status.as_u16()),
        "description": response.description,
        "payload_len": response.payload.len(),
        "payload": String::from_utf8_lossy(&response.payload),
    })
}

async fn s137_pull_request_limit_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s137-pull-request-limit")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S137 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S137".to_owned(),
            subjects: vec!["s137.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S137 create stream");
    for payload in ["m1", "m2"] {
        jetstream
            .publish("s137.in", payload.into())
            .await
            .expect("official async-nats S137 publish request")
            .await
            .expect("official async-nats S137 publish ack");
    }
    let _ = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("LALL".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            max_batch: 2,
            max_expires: Duration::from_secs(1),
            max_bytes: 1000,
            ..Default::default()
        })
        .await
        .expect("official async-nats S137 create LALL consumer");
    let _ = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("LB".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            max_batch: 2,
            ..Default::default()
        })
        .await
        .expect("official async-nats S137 create LB consumer");
    let _ = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("LE".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            max_expires: Duration::from_secs(1),
            ..Default::default()
        })
        .await
        .expect("official async-nats S137 create LE consumer");
    let _ = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("LE15".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            max_expires: Duration::from_millis(1_500),
            ..Default::default()
        })
        .await
        .expect("official async-nats S137 create LE15 consumer");
    let _ = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("LE500".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            max_expires: Duration::from_millis(500),
            ..Default::default()
        })
        .await
        .expect("official async-nats S137 create LE500 consumer");
    let _ = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("LE90".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            max_expires: Duration::from_secs(90),
            ..Default::default()
        })
        .await
        .expect("official async-nats S137 create LE90 consumer");
    let _ = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("LE1MS".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            max_expires: Duration::from_millis(1),
            ..Default::default()
        })
        .await
        .expect("official async-nats S137 create LE1MS consumer");
    let _ = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("LE1500US".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            max_expires: Duration::from_micros(1_500),
            ..Default::default()
        })
        .await
        .expect("official async-nats S137 create LE1500US consumer");
    let _ = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("LBY".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            max_bytes: 10,
            ..Default::default()
        })
        .await
        .expect("official async-nats S137 create LBY consumer");
    let _ = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("OK".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            max_batch: 2,
            max_expires: Duration::from_secs(1),
            max_bytes: 1000,
            ..Default::default()
        })
        .await
        .expect("official async-nats S137 create OK consumer");

    let batch_over = s137_raw_pull_request(
        &client,
        "S137",
        "LALL",
        r#"{"batch":3,"expires":1000000000,"max_bytes":1000}"#,
    )
    .await;
    let batch_priority = s137_raw_pull_request(
        &client,
        "S137",
        "LALL",
        r#"{"batch":3,"expires":2000000000,"max_bytes":2000}"#,
    )
    .await;
    let expires_over = s137_raw_pull_request(
        &client,
        "S137",
        "LALL",
        r#"{"batch":2,"expires":2000000000,"max_bytes":1000}"#,
    )
    .await;
    let expires_priority = s137_raw_pull_request(
        &client,
        "S137",
        "LALL",
        r#"{"batch":2,"expires":2000000000,"max_bytes":2000}"#,
    )
    .await;
    let bytes_over = s137_raw_pull_request(
        &client,
        "S137",
        "LALL",
        r#"{"batch":2,"expires":1000000000,"max_bytes":1001}"#,
    )
    .await;
    let batch_single = s137_raw_pull_request(&client, "S137", "LB", r#"{"batch":3}"#).await;
    let numeric_batch = s137_raw_pull_request(&client, "S137", "LB", "3").await;
    let expires_single =
        s137_raw_pull_request(&client, "S137", "LE", r#"{"expires":2000000000}"#).await;
    let expires_fractional =
        s137_raw_pull_request(&client, "S137", "LE15", r#"{"expires":2000000000}"#).await;
    let expires_millis =
        s137_raw_pull_request(&client, "S137", "LE500", r#"{"expires":600000000}"#).await;
    let expires_minutes =
        s137_raw_pull_request(&client, "S137", "LE90", r#"{"expires":100000000000}"#).await;
    let expires_one_millis =
        s137_raw_pull_request(&client, "S137", "LE1MS", r#"{"expires":2000000}"#).await;
    let expires_fractional_millis =
        s137_raw_pull_request(&client, "S137", "LE1500US", r#"{"expires":2000000}"#).await;
    let bytes_single = s137_raw_pull_request(&client, "S137", "LBY", r#"{"max_bytes":11}"#).await;
    let over_limit_info = s125_consumer_state_summary(&client, "S137", "LALL").await;

    let mut ok_sub = client
        .subscribe("s137ok")
        .await
        .expect("official async-nats S137 subscribe valid reply");
    client
        .flush()
        .await
        .expect("official async-nats S137 subscribe flush");
    client
        .publish_with_reply(
            "$JS.API.CONSUMER.MSG.NEXT.S137.OK",
            "s137ok",
            Bytes::from(
                json!({
                    "batch": 2,
                    "expires": 1_000_000_000u64,
                    "max_bytes": 1000,
                    "no_wait": true,
                })
                .to_string(),
            ),
        )
        .await
        .expect("official async-nats S137 publish valid request");
    client
        .flush()
        .await
        .expect("official async-nats S137 valid request flush");
    let mut ok_payloads: Vec<String> = Vec::new();
    let mut ok_statuses: Vec<Option<u16>> = Vec::new();
    let mut ok_ack_replies: Vec<String> = Vec::new();
    for _ in 0..2 {
        let message = tokio::time::timeout(Duration::from_secs(3), ok_sub.next())
            .await
            .expect("S137 valid pull delivery timed out")
            .expect("S137 valid pull subscriber closed");
        ok_payloads.push(String::from_utf8_lossy(&message.payload).to_string());
        ok_statuses.push(message.status.map(|status| status.as_u16()));
        if let Some(reply) = message.reply {
            ok_ack_replies.push(reply.to_string());
            client
                .publish(reply, Bytes::from_static(b"+ACK"))
                .await
                .expect("S137 publish ack");
        }
    }
    client.flush().await.expect("S137 ack flush");
    let ok_info = s125_consumer_state_summary(&client, "S137", "OK").await;
    let ok_ack_reply_shapes: Vec<String> = ok_ack_replies
        .iter()
        .map(|reply| {
            let tokens: Vec<&str> = reply.split('.').collect();
            if tokens.len() >= 9 {
                format!("{}.<ts>.<pending>", tokens[..7].join("."))
            } else {
                reply.clone()
            }
        })
        .collect();

    vec![json!({
        "batch_over": batch_over,
        "batch_priority": batch_priority,
        "expires_over": expires_over,
        "expires_priority": expires_priority,
        "bytes_over": bytes_over,
        "batch_single": batch_single,
        "numeric_batch": numeric_batch,
        "expires_single": expires_single,
        "expires_fractional": expires_fractional,
        "expires_millis": expires_millis,
        "expires_minutes": expires_minutes,
        "expires_one_millis": expires_one_millis,
        "expires_fractional_millis": expires_fractional_millis,
        "bytes_single": bytes_single,
        "over_limit_info": over_limit_info,
        "ok_payloads": ok_payloads,
        "ok_statuses": ok_statuses,
        "ok_ack_reply_count": ok_ack_replies.len(),
        "ok_ack_reply_shapes": ok_ack_reply_shapes,
        "ok_info": ok_info,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_request_limits_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-pull-request-limit-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S137 pull request limit server");
    let candidate_events = s137_pull_request_limit_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S137 event count");
    let event = &candidate_events[0];
    for (key, description) in [
        ("batch_over", "Exceeded MaxRequestBatch of 2"),
        ("batch_priority", "Exceeded MaxRequestBatch of 2"),
        ("expires_over", "Exceeded MaxRequestExpires of 1s"),
        ("expires_priority", "Exceeded MaxRequestExpires of 1s"),
        ("bytes_over", "Exceeded MaxRequestMaxBytes of 1000"),
        ("batch_single", "Exceeded MaxRequestBatch of 2"),
        ("numeric_batch", "Exceeded MaxRequestBatch of 2"),
        ("expires_single", "Exceeded MaxRequestExpires of 1s"),
        ("expires_fractional", "Exceeded MaxRequestExpires of 1.5s"),
        ("expires_millis", "Exceeded MaxRequestExpires of 500ms"),
        ("expires_minutes", "Exceeded MaxRequestExpires of 1m30s"),
        ("expires_one_millis", "Exceeded MaxRequestExpires of 1ms"),
        (
            "expires_fractional_millis",
            "Exceeded MaxRequestExpires of 1.5ms",
        ),
        ("bytes_single", "Exceeded MaxRequestMaxBytes of 10"),
    ] {
        assert_eq!(event[key]["status"], json!(409), "{key} status");
        assert_eq!(
            event[key]["description"],
            json!(description),
            "{key} description"
        );
        assert_eq!(event[key]["payload_len"], json!(0), "{key} payload_len");
        assert_eq!(event[key]["payload"], json!(""), "{key} payload");
    }
    assert_eq!(
        event["over_limit_info"],
        json!({
            "delivered_stream_seq": 0,
            "delivered_consumer_seq": 0,
            "ack_floor_stream_seq": 0,
            "ack_floor_consumer_seq": 0,
            "num_pending": 2,
            "num_ack_pending": 0,
            "num_redelivered": 0,
        })
    );
    assert_eq!(event["ok_payloads"], json!(["m1", "m2"]));
    assert_eq!(event["ok_statuses"], json!([null, null]));
    assert_eq!(event["ok_ack_reply_count"], json!(2));
    assert_eq!(
        event["ok_ack_reply_shapes"],
        json!([
            "$JS.ACK.S137.OK.1.1.1.<ts>.<pending>",
            "$JS.ACK.S137.OK.1.2.2.<ts>.<pending>",
        ])
    );
    assert_eq!(
        event["ok_info"],
        json!({
            "delivered_stream_seq": 2,
            "delivered_consumer_seq": 2,
            "ack_floor_stream_seq": 2,
            "ack_floor_consumer_seq": 2,
            "num_pending": 0,
            "num_ack_pending": 0,
            "num_redelivered": 0,
        })
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S137");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s137_pull_request_limit_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate pull request limit behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S137 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s138_consumer_limits_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s138-consumer-limits")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S138 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _ = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S138P".to_owned(),
            subjects: vec!["s138p.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S138 create plain stream");
    let _ = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S138L".to_owned(),
            subjects: vec!["s138l.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            consumer_limits: Some(async_nats::jetstream::stream::ConsumerLimits {
                inactive_threshold: Duration::from_secs(2),
                max_ack_pending: 7,
            }),
            ..Default::default()
        })
        .await
        .expect("official async-nats S138 create limited stream");

    let pd = s135_raw_consumer_request(
        &client,
        "S138P",
        "PD",
        json!({"durable_name": "PD", "ack_policy": "explicit"}),
        None,
        false,
    )
    .await;
    let pd_info = s136_consumer_config_summary(&client, "S138P", "PD").await;
    let pushd = s135_raw_consumer_request(
        &client,
        "S138P",
        "PUSH",
        json!({
            "durable_name": "PUSH",
            "deliver_subject": "s138pd",
            "ack_policy": "explicit",
        }),
        None,
        false,
    )
    .await;
    let pushd_info = s136_consumer_config_summary(&client, "S138P", "PUSH").await;
    let map_over = s135_raw_consumer_request(
        &client,
        "S138P",
        "MAPOVER",
        json!({
            "durable_name": "MAPOVER",
            "deliver_subject": "s138mo",
            "ack_policy": "explicit",
            "max_ack_pending": 51,
        }),
        None,
        false,
    )
    .await;
    let map_edge = s135_raw_consumer_request(
        &client,
        "S138P",
        "MAPEDGE",
        json!({
            "durable_name": "MAPEDGE",
            "deliver_subject": "s138me",
            "ack_policy": "explicit",
            "max_ack_pending": 50,
        }),
        None,
        false,
    )
    .await;
    let map_edge_info = s136_consumer_config_summary(&client, "S138P", "MAPEDGE").await;
    let mb_over = s135_raw_consumer_request(
        &client,
        "S138P",
        "MBOVER",
        json!({
            "durable_name": "MBOVER",
            "ack_policy": "explicit",
            "max_batch": 6,
            "max_ack_pending": 50,
        }),
        None,
        false,
    )
    .await;
    let mb_edge = s135_raw_consumer_request(
        &client,
        "S138P",
        "MBEDGE",
        json!({
            "durable_name": "MBEDGE",
            "ack_policy": "explicit",
            "max_batch": 5,
            "max_ack_pending": 50,
        }),
        None,
        false,
    )
    .await;
    let mb_edge_info = s136_consumer_config_summary(&client, "S138P", "MBEDGE").await;
    let exp_too_small = s135_raw_consumer_request(
        &client,
        "S138P",
        "EXPSMALL",
        json!({
            "durable_name": "EXPSMALL",
            "ack_policy": "explicit",
            "max_expires": 500_000,
            "max_ack_pending": 50,
        }),
        None,
        false,
    )
    .await;
    let exp_min = s135_raw_consumer_request(
        &client,
        "S138P",
        "EXPMIN",
        json!({
            "durable_name": "EXPMIN",
            "ack_policy": "explicit",
            "max_expires": 1_000_000,
            "max_ack_pending": 50,
        }),
        None,
        false,
    )
    .await;
    let exp_min_info = s136_consumer_config_summary(&client, "S138P", "EXPMIN").await;
    let ped_no_batch = s135_raw_consumer_request(
        &client,
        "S138P",
        "PEDNOBATCH",
        json!({
            "durable_name": "PEDNOBATCH",
            "ack_policy": "explicit",
            "max_ack_pending": 50,
        }),
        None,
        true,
    )
    .await;
    let ped_batch_ok = s135_raw_consumer_request(
        &client,
        "S138P",
        "PEDBATCH",
        json!({
            "durable_name": "PEDBATCH",
            "ack_policy": "explicit",
            "max_batch": 2,
            "max_ack_pending": 50,
        }),
        None,
        true,
    )
    .await;
    let ped_batch_ok_info = s136_consumer_config_summary(&client, "S138P", "PEDBATCH").await;
    let ped_ack_ok = s135_raw_consumer_request(
        &client,
        "S138P",
        "PEDACK",
        json!({
            "durable_name": "PEDACK",
            "deliver_subject": "s138pa",
            "ack_policy": "explicit",
            "max_ack_pending": 10,
        }),
        None,
        true,
    )
    .await;
    let ped_ack_ok_info = s136_consumer_config_summary(&client, "S138P", "PEDACK").await;
    let zero_ack_default = s135_raw_consumer_request(
        &client,
        "S138P",
        "ZEROACK",
        json!({
            "durable_name": "ZEROACK",
            "deliver_subject": "s138za",
            "ack_policy": "explicit",
            "max_ack_pending": 0,
        }),
        None,
        false,
    )
    .await;
    let zero_ack_default_info = s136_consumer_config_summary(&client, "S138P", "ZEROACK").await;

    let ld = s135_raw_consumer_request(
        &client,
        "S138L",
        "LD",
        json!({"durable_name": "LD", "ack_policy": "explicit"}),
        None,
        false,
    )
    .await;
    let ld_info = s136_consumer_config_summary(&client, "S138L", "LD").await;
    let leph = s135_raw_consumer_request(
        &client,
        "S138L",
        "LEPH",
        json!({"name": "LEPH", "ack_policy": "explicit"}),
        None,
        false,
    )
    .await;
    let leph_info = s136_consumer_config_summary(&client, "S138L", "LEPH").await;
    let lmap_over = s135_raw_consumer_request(
        &client,
        "S138L",
        "LMAPOVER",
        json!({
            "durable_name": "LMAPOVER",
            "deliver_subject": "s138lmo",
            "ack_policy": "explicit",
            "max_ack_pending": 8,
        }),
        None,
        false,
    )
    .await;
    let lmap_60 = s135_raw_consumer_request(
        &client,
        "S138L",
        "LMAP60",
        json!({
            "durable_name": "LMAP60",
            "deliver_subject": "s138l60",
            "ack_policy": "explicit",
            "max_ack_pending": 60,
        }),
        None,
        false,
    )
    .await;
    let lit_over = s135_raw_consumer_request(
        &client,
        "S138L",
        "LITOVER",
        json!({
            "durable_name": "LITOVER",
            "deliver_subject": "s138lito",
            "ack_policy": "explicit",
            "max_ack_pending": 7,
            "inactive_threshold": 3_000_000_000u64,
        }),
        None,
        false,
    )
    .await;
    let lit_edge = s135_raw_consumer_request(
        &client,
        "S138L",
        "LITEDGE",
        json!({
            "durable_name": "LITEDGE",
            "deliver_subject": "s138lite",
            "ack_policy": "explicit",
            "max_ack_pending": 7,
            "inactive_threshold": 2_000_000_000u64,
        }),
        None,
        false,
    )
    .await;
    let lit_edge_info = s136_consumer_config_summary(&client, "S138L", "LITEDGE").await;
    let lped_ack = s135_raw_consumer_request(
        &client,
        "S138L",
        "LPEDACK",
        json!({
            "durable_name": "LPEDACK",
            "deliver_subject": "s138lpa",
            "ack_policy": "explicit",
            "inactive_threshold": 2_000_000_000u64,
        }),
        None,
        true,
    )
    .await;
    let lped_it = s135_raw_consumer_request(
        &client,
        "S138L",
        "LPEDIT",
        json!({
            "durable_name": "LPEDIT",
            "deliver_subject": "s138lpi",
            "ack_policy": "explicit",
            "max_ack_pending": 7,
        }),
        None,
        true,
    )
    .await;
    let lped_ok = s135_raw_consumer_request(
        &client,
        "S138L",
        "LPEDOK",
        json!({
            "durable_name": "LPEDOK",
            "deliver_subject": "s138lpo",
            "ack_policy": "explicit",
            "max_ack_pending": 7,
            "inactive_threshold": 2_000_000_000u64,
        }),
        None,
        true,
    )
    .await;
    let lped_ok_info = s136_consumer_config_summary(&client, "S138L", "LPEDOK").await;
    let lzero_ack = s135_raw_consumer_request(
        &client,
        "S138L",
        "LZEROACK",
        json!({
            "durable_name": "LZEROACK",
            "deliver_subject": "s138lza",
            "ack_policy": "explicit",
            "max_ack_pending": 0,
            "inactive_threshold": 2_000_000_000u64,
        }),
        None,
        false,
    )
    .await;
    let lzero_ack_info = s136_consumer_config_summary(&client, "S138L", "LZEROACK").await;

    vec![json!({
        "pd": pd,
        "pd_info": pd_info,
        "pushd": pushd,
        "pushd_info": pushd_info,
        "map_over": map_over,
        "map_edge": map_edge,
        "map_edge_info": map_edge_info,
        "mb_over": mb_over,
        "mb_edge": mb_edge,
        "mb_edge_info": mb_edge_info,
        "exp_too_small": exp_too_small,
        "exp_min": exp_min,
        "exp_min_info": exp_min_info,
        "ped_no_batch": ped_no_batch,
        "ped_batch_ok": ped_batch_ok,
        "ped_batch_ok_info": ped_batch_ok_info,
        "ped_ack_ok": ped_ack_ok,
        "ped_ack_ok_info": ped_ack_ok_info,
        "zero_ack_default": zero_ack_default,
        "zero_ack_default_info": zero_ack_default_info,
        "ld": ld,
        "ld_info": ld_info,
        "leph": leph,
        "leph_info": leph_info,
        "lmap_over": lmap_over,
        "lmap_60": lmap_60,
        "lit_over": lit_over,
        "lit_edge": lit_edge,
        "lit_edge_info": lit_edge_info,
        "lped_ack": lped_ack,
        "lped_it": lped_it,
        "lped_ok": lped_ok,
        "lped_ok_info": lped_ok_info,
        "lzero_ack": lzero_ack,
        "lzero_ack_info": lzero_ack_info,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_server_and_stream_limits_match_reference_nats_server() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-consumer-limits-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n  limits {{\n    max_request_batch: 5\n    max_ack_pending: 50\n  }}\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S138 consumer limits server");
    let candidate_events = s138_consumer_limits_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S138 event count");
    let event = &candidate_events[0];
    for (key, err_code, description) in [
        (
            "map_over",
            10121,
            "consumer max ack pending exceeds system limit of 50",
        ),
        (
            "mb_over",
            10125,
            "consumer max request batch exceeds server limit of 5",
        ),
        (
            "exp_too_small",
            10115,
            "consumer max request expires needs to be >= 1ms",
        ),
        (
            "ped_no_batch",
            10157,
            "pedantic mode: max_request_batch must be set if it's JetStream limits are set",
        ),
        (
            "lmap_over",
            10121,
            "consumer max ack pending exceeds system limit of 7",
        ),
        (
            "lmap_60",
            10121,
            "consumer max ack pending exceeds system limit of 50",
        ),
        (
            "lit_over",
            10153,
            "consumer inactive threshold exceeds system limit of 2s",
        ),
        (
            "lped_ack",
            10157,
            "pedantic mode: max_ack_pending must be set if it's configured in stream limits",
        ),
        (
            "lped_it",
            10157,
            "pedantic mode: inactive_threshold must be set if it's configured in stream limits",
        ),
    ] {
        assert_eq!(
            event[key]["type"],
            json!("io.nats.jetstream.api.v1.consumer_create_response"),
            "{key} type"
        );
        assert_eq!(event[key]["error_present"], json!(true), "{key} error");
        assert_eq!(event[key]["error"]["code"], json!(400), "{key} code");
        assert_eq!(
            event[key]["error"]["err_code"],
            json!(err_code),
            "{key} err_code"
        );
        assert_eq!(
            event[key]["error"]["description"],
            json!(description),
            "{key} description"
        );
    }
    for key in [
        "pd",
        "pushd",
        "map_edge",
        "mb_edge",
        "exp_min",
        "ped_batch_ok",
        "ped_ack_ok",
        "zero_ack_default",
        "ld",
        "leph",
        "lit_edge",
        "lped_ok",
        "lzero_ack",
    ] {
        assert_eq!(
            event[key]["error_present"],
            json!(false),
            "{key} should succeed"
        );
    }
    assert_eq!(event["pd_info"]["max_ack_pending"], json!(50));
    assert_eq!(event["pd_info"]["max_batch"], json!(5));
    assert_eq!(event["pd_info"]["max_waiting"], json!(512));
    assert_eq!(event["pd_info"]["max_expires"], Value::Null);
    assert_eq!(event["pd_info"]["inactive_threshold"], Value::Null);
    assert_eq!(event["pd_info"]["deliver_subject"], Value::Null);
    assert_eq!(event["pushd_info"]["max_ack_pending"], json!(50));
    assert_eq!(event["pushd_info"]["max_batch"], Value::Null);
    assert_eq!(event["pushd_info"]["max_waiting"], Value::Null);
    assert_eq!(event["map_edge_info"]["max_ack_pending"], json!(50));
    assert_eq!(event["mb_edge_info"]["max_batch"], json!(5));
    assert_eq!(event["mb_edge_info"]["max_ack_pending"], json!(50));
    assert_eq!(event["exp_min_info"]["max_expires"], json!(1_000_000));
    assert_eq!(event["exp_min_info"]["max_batch"], json!(5));
    assert_eq!(event["ped_batch_ok_info"]["max_batch"], json!(2));
    assert_eq!(event["ped_batch_ok_info"]["max_ack_pending"], json!(50));
    assert_eq!(event["ped_ack_ok_info"]["max_ack_pending"], json!(10));
    assert_eq!(event["ped_ack_ok_info"]["max_batch"], Value::Null);
    assert_eq!(event["ped_ack_ok_info"]["max_waiting"], Value::Null);
    assert_eq!(event["zero_ack_default_info"]["max_ack_pending"], json!(50));
    assert_eq!(event["ld_info"]["max_ack_pending"], json!(7));
    assert_eq!(
        event["ld_info"]["inactive_threshold"],
        json!(2_000_000_000u64)
    );
    assert_eq!(event["ld_info"]["max_batch"], json!(5));
    assert_eq!(event["ld_info"]["max_waiting"], json!(512));
    assert_eq!(event["leph_info"]["max_ack_pending"], json!(7));
    assert_eq!(
        event["leph_info"]["inactive_threshold"],
        json!(2_000_000_000u64)
    );
    assert_eq!(event["leph_info"]["max_batch"], json!(5));
    assert_eq!(
        event["lit_edge_info"]["inactive_threshold"],
        json!(2_000_000_000u64)
    );
    assert_eq!(event["lit_edge_info"]["max_ack_pending"], json!(7));
    assert_eq!(event["lped_ok_info"]["max_ack_pending"], json!(7));
    assert_eq!(
        event["lped_ok_info"]["inactive_threshold"],
        json!(2_000_000_000u64)
    );
    assert_eq!(event["lzero_ack_info"]["max_ack_pending"], json!(7));

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S138");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s138_consumer_limits_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate consumer server/stream limits behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S138 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s139_consumer_replicas_view(
    client: &async_nats::Client,
    stream: &str,
    consumer: &str,
) -> Value {
    let response = client
        .request(
            format!("$JS.API.CONSUMER.INFO.{stream}.{consumer}"),
            Bytes::new(),
        )
        .await
        .expect("official async-nats S139 consumer info");
    let value: Value = serde_json::from_slice(&response.payload)
        .expect("official async-nats S139 consumer info JSON");
    json!({
        "name": value["config"]["name"],
        "num_replicas": value["config"]["num_replicas"],
    })
}

async fn s139_consumer_validation_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let _ = monitor_port;
    let client = async_nats::ConnectOptions::new()
        .name("s139-consumer-validation")
        .connect(format!("nats://127.0.0.1:{tcp_port}"))
        .await
        .expect("official async-nats S139 client connects");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _ = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S139".to_owned(),
            subjects: vec!["s139.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S139 create stream");
    let _ = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "S139C".to_owned(),
            subjects: vec!["cyc.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official async-nats S139 create cycle stream");

    let push_wait_over = s135_raw_consumer_request(
        &client,
        "S139",
        "PUSHWAIT",
        json!({
            "durable_name": "PUSHWAIT",
            "deliver_subject": "s139pw",
            "ack_policy": "explicit",
            "max_waiting": 5,
        }),
        None,
        false,
    )
    .await;
    let push_wait_neg_pedantic = s135_raw_consumer_request(
        &client,
        "S139",
        "PUSHNEG",
        json!({
            "durable_name": "PUSHNEG",
            "deliver_subject": "s139pn",
            "ack_policy": "explicit",
            "max_waiting": -1,
        }),
        None,
        true,
    )
    .await;
    let push_wait_neg = s135_raw_consumer_request(
        &client,
        "S139",
        "PUSHNEGN",
        json!({
            "durable_name": "PUSHNEGN",
            "deliver_subject": "s139pnn",
            "ack_policy": "explicit",
            "max_waiting": -1,
        }),
        None,
        false,
    )
    .await;
    let push_wait_neg_info = s136_consumer_config_summary(&client, "S139", "PUSHNEGN").await;
    let push_wait_zero = s135_raw_consumer_request(
        &client,
        "S139",
        "PUSHZERO",
        json!({
            "durable_name": "PUSHZERO",
            "deliver_subject": "s139pz",
            "ack_policy": "explicit",
            "max_waiting": 0,
        }),
        None,
        false,
    )
    .await;
    let push_wait_zero_info = s136_consumer_config_summary(&client, "S139", "PUSHZERO").await;
    let pull_wait_explicit = s135_raw_consumer_request(
        &client,
        "S139",
        "PULLW",
        json!({
            "durable_name": "PULLW",
            "ack_policy": "explicit",
            "max_waiting": 7,
        }),
        None,
        false,
    )
    .await;
    let pull_wait_explicit_info = s136_consumer_config_summary(&client, "S139", "PULLW").await;
    let pull_wait_default = s135_raw_consumer_request(
        &client,
        "S139",
        "PULLWDEF",
        json!({"durable_name": "PULLWDEF", "ack_policy": "explicit"}),
        None,
        false,
    )
    .await;
    let pull_wait_default_info = s136_consumer_config_summary(&client, "S139", "PULLWDEF").await;
    let pull_wait_zero = s135_raw_consumer_request(
        &client,
        "S139",
        "PULLWZERO",
        json!({
            "durable_name": "PULLWZERO",
            "ack_policy": "explicit",
            "max_waiting": 0,
        }),
        None,
        false,
    )
    .await;
    let pull_wait_zero_info = s136_consumer_config_summary(&client, "S139", "PULLWZERO").await;
    let pull_wait_neg = s135_raw_consumer_request(
        &client,
        "S139",
        "PULLWNEG",
        json!({
            "durable_name": "PULLWNEG",
            "ack_policy": "explicit",
            "max_waiting": -3,
        }),
        None,
        false,
    )
    .await;
    let pull_wait_neg_info = s136_consumer_config_summary(&client, "S139", "PULLWNEG").await;

    let name_star = s135_raw_consumer_request(
        &client,
        "S139",
        "bad*name",
        json!({
            "deliver_subject": "s139ns",
            "ack_policy": "explicit",
        }),
        None,
        false,
    )
    .await;
    let name_gt = s135_raw_consumer_request(
        &client,
        "S139",
        "bad>name",
        json!({
            "deliver_subject": "s139ng",
            "ack_policy": "explicit",
        }),
        None,
        false,
    )
    .await;
    let name_path_slash = s135_raw_consumer_request(
        &client,
        "S139",
        "bad/name",
        json!({
            "deliver_subject": "s139nsl",
            "ack_policy": "explicit",
        }),
        None,
        false,
    )
    .await;
    let name_path_backslash = s135_raw_consumer_request(
        &client,
        "S139",
        "bad\\name",
        json!({
            "deliver_subject": "s139nbk",
            "ack_policy": "explicit",
        }),
        None,
        false,
    )
    .await;
    let deliver_invalid = s135_raw_consumer_request(
        &client,
        "S139",
        "DINVALID",
        json!({
            "durable_name": "DINVALID",
            "deliver_subject": "s139..bad",
            "ack_policy": "explicit",
        }),
        None,
        false,
    )
    .await;
    let deliver_reserved = s135_raw_consumer_request(
        &client,
        "S139",
        "DRES",
        json!({
            "durable_name": "DRES",
            "deliver_subject": "$JS.API.SOME.THING",
            "ack_policy": "explicit",
        }),
        None,
        false,
    )
    .await;
    let deliver_cycle_wildcard = s135_raw_consumer_request(
        &client,
        "S139C",
        "CYCLE1",
        json!({
            "durable_name": "CYCLE1",
            "deliver_subject": "cyc.deliver",
            "ack_policy": "explicit",
        }),
        None,
        false,
    )
    .await;
    let deliver_cycle_literal = s135_raw_consumer_request(
        &client,
        "S139C",
        "CYCLE2",
        json!({
            "durable_name": "CYCLE2",
            "deliver_subject": "cyc.single",
            "ack_policy": "explicit",
        }),
        None,
        false,
    )
    .await;
    let deliver_ok = s135_raw_consumer_request(
        &client,
        "S139C",
        "OKDEL",
        json!({
            "durable_name": "OKDEL",
            "deliver_subject": "cycdeliver",
            "ack_policy": "explicit",
        }),
        None,
        false,
    )
    .await;
    let deliver_ok_info = s136_consumer_config_summary(&client, "S139C", "OKDEL").await;
    let replicas_over = s135_raw_consumer_request(
        &client,
        "S139",
        "REPOVER",
        json!({
            "durable_name": "REPOVER",
            "deliver_subject": "s139ro",
            "ack_policy": "explicit",
            "num_replicas": 2,
        }),
        None,
        false,
    )
    .await;
    let replicas_negative = s135_raw_consumer_request(
        &client,
        "S139",
        "REPNEG",
        json!({
            "durable_name": "REPNEG",
            "deliver_subject": "s139rn",
            "ack_policy": "explicit",
            "num_replicas": -1,
        }),
        None,
        false,
    )
    .await;
    let replicas_zero = s135_raw_consumer_request(
        &client,
        "S139",
        "REPZERO",
        json!({
            "durable_name": "REPZERO",
            "deliver_subject": "s139rz",
            "ack_policy": "explicit",
            "num_replicas": 0,
        }),
        None,
        false,
    )
    .await;
    let replicas_zero_view = s139_consumer_replicas_view(&client, "S139", "REPZERO").await;
    let replicas_one = s135_raw_consumer_request(
        &client,
        "S139",
        "REPONE",
        json!({
            "durable_name": "REPONE",
            "deliver_subject": "s139r1",
            "ack_policy": "explicit",
            "num_replicas": 1,
        }),
        None,
        false,
    )
    .await;
    let replicas_one_view = s139_consumer_replicas_view(&client, "S139", "REPONE").await;

    vec![json!({
        "push_wait_over": push_wait_over,
        "push_wait_neg_pedantic": push_wait_neg_pedantic,
        "push_wait_neg": push_wait_neg,
        "push_wait_neg_info": push_wait_neg_info,
        "push_wait_zero": push_wait_zero,
        "push_wait_zero_info": push_wait_zero_info,
        "pull_wait_explicit": pull_wait_explicit,
        "pull_wait_explicit_info": pull_wait_explicit_info,
        "pull_wait_default": pull_wait_default,
        "pull_wait_default_info": pull_wait_default_info,
        "pull_wait_zero": pull_wait_zero,
        "pull_wait_zero_info": pull_wait_zero_info,
        "pull_wait_neg": pull_wait_neg,
        "pull_wait_neg_info": pull_wait_neg_info,
        "name_star": name_star,
        "name_gt": name_gt,
        "name_path_slash": name_path_slash,
        "name_path_backslash": name_path_backslash,
        "deliver_invalid": deliver_invalid,
        "deliver_reserved": deliver_reserved,
        "deliver_cycle_wildcard": deliver_cycle_wildcard,
        "deliver_cycle_literal": deliver_cycle_literal,
        "deliver_ok": deliver_ok,
        "deliver_ok_info": deliver_ok_info,
        "replicas_over": replicas_over,
        "replicas_negative": replicas_negative,
        "replicas_zero": replicas_zero,
        "replicas_zero_view": replicas_zero_view,
        "replicas_one": replicas_one,
        "replicas_one_view": replicas_one_view,
    })]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_push_max_waiting_deliver_subject_names_and_replicas_match_reference_nats_server()
{
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("js-consumer-validation-{}", std::process::id()));
    let candidate_store = root.join("candidate-store");
    let reference_store = root.join("reference-store");
    std::fs::create_dir_all(&candidate_store).unwrap();
    std::fs::create_dir_all(&reference_store).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16, store_dir: &Path| {
        let store_dir = store_dir.to_string_lossy().replace('\\', "/");
        format!(
            "host: \"127.0.0.1\"\nport: {tcp_port}\nhttp_port: {monitor_port}\njetstream {{\n  store_dir: \"{store_dir}\"\n}}\n"
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = root.join("candidate.conf");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port, &candidate_store),
    )
    .unwrap();
    let mut config = ServerConfig::default();
    config.load_config_file(&candidate_config_path).unwrap();
    let candidate = Server::start(config)
        .await
        .expect("start candidate S139 consumer validation server");
    let candidate_events = s139_consumer_validation_scenario(
        candidate.addr().port(),
        candidate.monitor_addr().unwrap().port(),
    )
    .await;
    candidate.shutdown().await;

    assert_eq!(candidate_events.len(), 1, "S139 event count");
    let event = &candidate_events[0];
    for (key, code, err_code, description) in [
        (
            "push_wait_over",
            400,
            10080,
            "consumer in push mode can not set max waiting",
        ),
        (
            "push_wait_neg_pedantic",
            400,
            10157,
            "pedantic mode: max_waiting must not be negative",
        ),
        (
            "name_star",
            500,
            10052,
            "consumer name can not contain '.', '*', '>', '\\', '/'",
        ),
        (
            "name_gt",
            500,
            10052,
            "consumer name can not contain '.', '*', '>', '\\', '/'",
        ),
        (
            "name_path_slash",
            400,
            10127,
            "Consumer name can not contain path separators",
        ),
        (
            "name_path_backslash",
            400,
            10127,
            "Consumer name can not contain path separators",
        ),
        (
            "deliver_invalid",
            400,
            10112,
            "invalid push consumer deliver subject",
        ),
        (
            "deliver_reserved",
            400,
            10112,
            "invalid push consumer deliver subject",
        ),
        (
            "deliver_cycle_wildcard",
            400,
            10081,
            "consumer deliver subject forms a cycle",
        ),
        (
            "deliver_cycle_literal",
            400,
            10081,
            "consumer deliver subject forms a cycle",
        ),
        (
            "replicas_over",
            500,
            10074,
            "replicas > 1 not supported in non-clustered mode",
        ),
        (
            "replicas_negative",
            400,
            10133,
            "replicas count cannot be negative",
        ),
    ] {
        assert_eq!(
            event[key]["type"],
            json!("io.nats.jetstream.api.v1.consumer_create_response"),
            "{key} type"
        );
        assert_eq!(event[key]["error_present"], json!(true), "{key} error");
        assert_eq!(event[key]["error"]["code"], json!(code), "{key} code");
        assert_eq!(
            event[key]["error"]["err_code"],
            json!(err_code),
            "{key} err_code"
        );
        assert_eq!(
            event[key]["error"]["description"],
            json!(description),
            "{key} description"
        );
    }
    for key in [
        "push_wait_neg",
        "push_wait_zero",
        "pull_wait_explicit",
        "pull_wait_default",
        "pull_wait_zero",
        "pull_wait_neg",
        "deliver_ok",
        "replicas_zero",
        "replicas_one",
    ] {
        assert_eq!(
            event[key]["error_present"],
            json!(false),
            "{key} should succeed"
        );
    }
    assert_eq!(event["push_wait_neg_info"]["max_waiting"], Value::Null);
    assert_eq!(
        event["push_wait_neg_info"]["deliver_subject"],
        json!("s139pnn")
    );
    assert_eq!(event["push_wait_neg_info"]["max_ack_pending"], json!(1000));
    assert_eq!(event["push_wait_zero_info"]["max_waiting"], Value::Null);
    assert_eq!(
        event["push_wait_zero_info"]["deliver_subject"],
        json!("s139pz")
    );
    assert_eq!(event["pull_wait_explicit_info"]["max_waiting"], json!(7));
    assert_eq!(
        event["pull_wait_explicit_info"]["deliver_subject"],
        Value::Null
    );
    assert_eq!(event["pull_wait_default_info"]["max_waiting"], json!(512));
    assert_eq!(event["pull_wait_zero_info"]["max_waiting"], json!(512));
    assert_eq!(event["pull_wait_neg_info"]["max_waiting"], json!(512));
    assert_eq!(
        event["deliver_ok_info"]["deliver_subject"],
        json!("cycdeliver")
    );
    assert_eq!(event["deliver_ok_info"]["max_waiting"], Value::Null);
    assert_eq!(
        event["replicas_zero_view"],
        json!({"name": "REPZERO", "num_replicas": 0})
    );
    assert_eq!(
        event["replicas_one_view"],
        json!({"name": "REPONE", "num_replicas": 1})
    );

    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let mut reference_events = Vec::new();
    let mut reference_servers = Vec::new();
    if let Some(reference) = reference.as_ref() {
        let reference_path = PathBuf::from(reference.as_os_str());
        assert!(
            reference_path.is_file(),
            "missing reference binary {reference_path:?}"
        );
        let reference_tcp_port = free_port();
        let reference_monitor_port = free_port();
        let reference_config_path = root.join("reference.conf");
        std::fs::write(
            &reference_config_path,
            config_template(reference_tcp_port, reference_monitor_port, &reference_store),
        )
        .unwrap();
        let child = Command::new(&reference_path)
            .arg("-c")
            .arg(&reference_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn reference nats-server for S139");
        let mut reference_server = ReferenceServer {
            child,
            directory: root.clone(),
        };
        wait_for_port(reference_tcp_port, Some(&mut reference_server.child)).await;
        wait_for_port(reference_monitor_port, Some(&mut reference_server.child)).await;
        let _ = s86_wait_zero_connections(reference_monitor_port).await;
        reference_events =
            s139_consumer_validation_scenario(reference_tcp_port, reference_monitor_port).await;
        reference_servers.push(reference_server);
    }
    if reference.is_some() {
        assert_eq!(
            candidate_events, reference_events,
            "candidate consumer push max_waiting/deliver subject/name/replicas behavior differs from nats-server v2.15.4"
        );
    } else {
        eprintln!("NATS_RS_REFERENCE_BIN is not set; skipping S139 reference diff");
    }
    drop(reference_servers);
    let _ = std::fs::remove_dir_all(&root);
}

async fn s80_slow_consumer_log_scenario(tcp_port: u16, monitor_port: u16) -> Vec<Value> {
    let mut events = Vec::new();
    let slow_stream = s68_slow_client(tcp_port, "s80-slow").await;
    let publisher = s68_connect(tcp_port, "s80-pub").await;
    let payload = Bytes::from(vec![b'x'; 65_536]);
    for _ in 0..256 {
        publisher
            .publish("slow", payload.clone())
            .await
            .expect("S80 publisher publish");
    }
    let _flush_ok = publisher.flush().await.is_ok();
    let closed = wait_connz_names_and_total(
        monitor_port,
        "/connz?state=closed&user=slow&auth=1&subs=1",
        &["s80-slow"],
        1,
    )
    .await;
    let varz = http_json(monitor_port, "/varz").await;
    events.push(json!({
        "event": "slow_consumer_varz",
        "slow_consumers": varz["slow_consumers"],
        "slow_consumer_stats": varz["slow_consumer_stats"],
    }));
    events.push(json!({
        "event": "closed_slow_record",
        "name": closed["connections"][0]["name"],
        "reason": closed["connections"][0]["reason"],
        "subscriptions": closed["connections"][0]["subscriptions"],
    }));
    drop(publisher);
    drop(slow_stream);
    events
}

async fn s80_run_log_server(
    binary: &Path,
    config_path: &Path,
    stderr_path: &Path,
    tcp_port: u16,
    monitor_port: u16,
) -> (Vec<Value>, Vec<String>) {
    let stderr = std::fs::File::create(stderr_path).unwrap();
    let mut child = Command::new(binary)
        .arg("-c")
        .arg(config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr))
        .spawn()
        .unwrap_or_else(|error| panic!("spawn {}: {error}", binary.display()));
    wait_for_port(tcp_port, Some(&mut child)).await;
    wait_for_port(monitor_port, Some(&mut child)).await;
    let events = s80_slow_consumer_log_scenario(tcp_port, monitor_port).await;
    let _ = child.kill();
    let _ = child.wait();
    let log = std::fs::read_to_string(stderr_path).unwrap_or_default();
    let notices = log
        .lines()
        .filter_map(|line| {
            line.find("Slow Consumer")
                .map(|start| line[start..].trim().to_owned())
        })
        .collect::<Vec<_>>();
    (events, notices)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_consumer_pending_notice_matches_reference_nats_server() {
    let reference = std::env::var_os("NATS_RS_REFERENCE_BIN");
    let candidate = std::env::var_os("NATS_RS_CANDIDATE_BIN");
    let (Some(reference), Some(candidate)) = (reference, candidate) else {
        eprintln!(
            "NATS_RS_REFERENCE_BIN/NATS_RS_CANDIDATE_BIN is not set; skipping slow-consumer notice log differential"
        );
        return;
    };
    let reference = PathBuf::from(reference);
    let candidate = PathBuf::from(candidate);
    assert!(
        reference.is_file(),
        "missing reference binary {reference:?}"
    );
    assert!(
        candidate.is_file(),
        "missing candidate binary {candidate:?}"
    );

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!(
            "slow-consumer-notice-differential-{}",
            std::process::id()
        ));
    std::fs::create_dir_all(&root).unwrap();
    let directory = root.join("slow_consumer_notice");
    std::fs::create_dir_all(&directory).unwrap();
    let config_template = |tcp_port: u16, monitor_port: u16| {
        format!(
            r#"host: "127.0.0.1"
port: {tcp_port}
http_port: {monitor_port}
max_payload: 65536
max_pending: 65536
authorization {{
  users: [
    {{ user: "slow", password: "slowpw" }}
    {{ user: "pub", password: "pubpw" }}
  ]
}}
"#
        )
    };

    let candidate_tcp_port = free_port();
    let candidate_monitor_port = free_port();
    let candidate_config_path = directory.join("candidate.conf");
    let candidate_stderr_path = directory.join("candidate.err");
    std::fs::write(
        &candidate_config_path,
        config_template(candidate_tcp_port, candidate_monitor_port),
    )
    .unwrap();
    let (mut candidate_events, candidate_notices) = s80_run_log_server(
        &candidate,
        &candidate_config_path,
        &candidate_stderr_path,
        candidate_tcp_port,
        candidate_monitor_port,
    )
    .await;

    let reference_tcp_port = free_port();
    let reference_monitor_port = free_port();
    let reference_config_path = directory.join("reference.conf");
    let reference_stderr_path = directory.join("reference.err");
    std::fs::write(
        &reference_config_path,
        config_template(reference_tcp_port, reference_monitor_port),
    )
    .unwrap();
    let (mut reference_events, reference_notices) = s80_run_log_server(
        &reference,
        &reference_config_path,
        &reference_stderr_path,
        reference_tcp_port,
        reference_monitor_port,
    )
    .await;
    candidate_events.push(json!({
        "event": "slow_consumer_notices",
        "notices": candidate_notices,
    }));
    reference_events.push(json!({
        "event": "slow_consumer_notices",
        "notices": reference_notices,
    }));
    assert_eq!(
        candidate_events, reference_events,
        "candidate slow consumer notice differs from nats-server v2.15.4"
    );
    let _ = std::fs::remove_dir_all(&root);
}
