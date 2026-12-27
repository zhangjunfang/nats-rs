//! Minimal RFC 6455 WebSocket transport for NATS client connections.
//!
//! The implementation covers the upstream v2.15.4 default WebSocket data
//! path: the HTTP upgrade handshake (including `Nats-No-Masking`), masked
//! client frames, fragmented data messages, Ping/Pong/Close control frames
//! and unmasked binary server frames. Origin checks, response headers and
//! `permessage-deflate` configuration are validated by the server options
//! layer; compression negotiation itself is not implemented yet.

use std::collections::HashMap;
use std::io;
use std::io::{Read as _, Write as _};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use flate2::Compression as FlateCompression;
use flate2::read::DeflateDecoder;
use flate2::write::DeflateEncoder;
use sha1::{Digest, Sha1};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream};
use tokio::sync::mpsc;

use crate::config::WebsocketConfig;

pub type BoxedRead = Box<dyn AsyncRead + Send + Unpin>;
pub type BoxedWrite = Box<dyn AsyncWrite + Send + Unpin>;

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_HANDSHAKE_BYTES: usize = 64 * 1024;
const MAX_FRAME_PAYLOAD: u64 = 64 * 1024 * 1024;
const INBOUND_DUPLEX_BUFFER: usize = 64 * 1024;
const OUTBOUND_DUPLEX_BUFFER: usize = 64 * 1024;
const WS_COMPRESS_THRESHOLD: usize = 64;
const COMPRESS_LAST_BLOCK: [u8; 9] = [0x00, 0x00, 0xff, 0xff, 0x01, 0x00, 0x00, 0xff, 0xff];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Origin {
    https: bool,
    host: String,
    port: u16,
}

#[derive(Debug, Clone)]
pub struct UpgradeOptions {
    /// Zero means no explicit upgrade deadline, matching upstream.
    pub handshake_timeout: Duration,
    pub same_origin: bool,
    pub allowed_origins: Vec<Origin>,
    pub response_headers: Vec<(String, String)>,
    /// True when the upgrade runs inside TLS (wss); affects the default port
    /// used for the same-origin Host comparison.
    pub tls: bool,
    /// Negotiate permessage-deflate when the client offers it.
    pub compression: bool,
    /// Maximum decompressed NATS payload per WebSocket message.
    pub max_payload: usize,
}

impl Default for UpgradeOptions {
    fn default() -> Self {
        Self {
            handshake_timeout: Duration::ZERO,
            same_origin: false,
            allowed_origins: Vec::new(),
            response_headers: Vec::new(),
            tls: false,
            compression: false,
            max_payload: 1024 * 1024,
        }
    }
}

impl UpgradeOptions {
    fn check_origin(&self, headers: &[(String, String)]) -> Result<(), String> {
        if !self.same_origin && self.allowed_origins.is_empty() {
            return Ok(());
        }
        let header = |name: &str| {
            headers
                .iter()
                .find(|(candidate, _)| candidate == name)
                .map(|(_, value)| value.as_str())
                .filter(|value| !value.is_empty())
        };
        let Some(raw_origin) = header("origin").or_else(|| header("sec-websocket-origin")) else {
            return Ok(());
        };
        let origin = parse_origin_url(raw_origin)?;
        if self.same_origin {
            let host = header("host").unwrap_or_default();
            let request = parse_host_header(host, self.tls)?;
            if origin != request {
                return Err("not same origin".into());
            }
        }
        if !self.allowed_origins.is_empty() && !self.allowed_origins.contains(&origin) {
            return Err("not in the allowed list".into());
        }
        Ok(())
    }
}

fn parse_authority(raw: &str, default_port: u16) -> Result<(String, u16), String> {
    let authority = raw.rsplit_once('@').map_or(raw, |(_, host)| host);
    if authority.is_empty() {
        return Err("host is required".into());
    }
    let (host, port_text) = if let Some(rest) = authority.strip_prefix('[') {
        let Some(end) = rest.find(']') else {
            return Err("missing ']' in host".into());
        };
        let after = &rest[end + 1..];
        let port = if after.is_empty() {
            None
        } else if let Some(port) = after.strip_prefix(':') {
            Some(port)
        } else {
            return Err("invalid host".into());
        };
        (rest[..end].to_owned(), port)
    } else if let Some((host, port)) = authority.rsplit_once(':') {
        if host.contains(':') {
            return Err("invalid host".into());
        }
        (host.to_owned(), Some(port))
    } else {
        (authority.to_owned(), None)
    };
    if host.is_empty() {
        return Err("host is required".into());
    }
    if host
        .bytes()
        .any(|byte| byte.is_ascii_whitespace() || matches!(byte, b'/' | b'?' | b'#'))
    {
        return Err("invalid host".into());
    }
    let port = match port_text {
        Some(text) => {
            let port = text.parse::<u16>().map_err(|_| "invalid port".to_owned())?;
            if port == 0 {
                return Err("invalid port".into());
            }
            port
        }
        None => default_port,
    };
    Ok((host.to_ascii_lowercase(), port))
}

fn parse_origin_url(raw: &str) -> Result<Origin, String> {
    let Some((scheme, rest)) = raw.split_once("://") else {
        return Err("allowed origins must be absolute URLs with http or https scheme".into());
    };
    let https = match scheme.to_ascii_lowercase().as_str() {
        "http" => false,
        "https" => true,
        _ => return Err("allowed origins must be absolute URLs with http or https scheme".into()),
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if authority.is_empty() {
        return Err("host is required".into());
    }
    let (host, port) = parse_authority(authority, if https { 443 } else { 80 })?;
    Ok(Origin { https, host, port })
}

fn parse_host_header(raw: &str, tls: bool) -> Result<Origin, String> {
    let default_port = if tls { 443 } else { 80 };
    let (host, port) = parse_authority(raw, default_port)?;
    Ok(Origin {
        https: tls,
        host,
        port,
    })
}

fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

/// Validate the WebSocket-only configuration subset before binding listeners.
pub fn validate_websocket_options(websocket: &WebsocketConfig) -> Result<(), String> {
    for origin in &websocket.allowed_origins {
        parse_origin_url(origin)
            .map_err(|error| format!("unable to parse allowed origin {origin:?}: {error}"))?;
    }
    for (name, value) in &websocket.headers {
        if !name.bytes().all(is_token_byte) {
            return Err(format!("websocket: invalid header name {name:?}"));
        }
        let lower = name.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "host" | "content-length" | "connection" | "upgrade" | "nats-no-masking"
        ) {
            return Err(format!("websocket: invalid header {name:?} not allowed"));
        }
        if lower.starts_with("sec-websocket-") {
            return Err(format!(
                "websocket: invalid header {name:?}, \"Sec-WebSocket-\" prefix not allowed"
            ));
        }
        if value.contains(['\r', '\n']) {
            return Err(format!("websocket: invalid header {name:?} value"));
        }
    }
    Ok(())
}

pub fn upgrade_options(
    websocket: &WebsocketConfig,
    tls: bool,
    max_payload: usize,
) -> Result<UpgradeOptions, String> {
    let allowed_origins = websocket
        .allowed_origins
        .iter()
        .map(|origin| parse_origin_url(origin))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(UpgradeOptions {
        handshake_timeout: websocket.handshake_timeout,
        same_origin: websocket.same_origin,
        allowed_origins,
        response_headers: websocket.headers.clone(),
        tls,
        compression: websocket.compression,
        max_payload,
    })
}

enum ControlFrame {
    Pong(Vec<u8>),
    Close(Option<(u16, Vec<u8>)>),
}

/// Byte-stream adapter over a completed WebSocket upgrade.
///
/// Dropping the adapter stops the reader pump (which in turn closes the
/// writer pump after any final close frame).
pub struct WebSocketIo {
    read: DuplexStream,
    write: DuplexStream,
    _stop_reader: mpsc::Sender<()>,
}

impl AsyncRead for WebSocketIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.read).poll_read(cx, buf)
    }
}

impl AsyncWrite for WebSocketIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.write).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.write).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.write).poll_shutdown(cx)
    }
}

pub struct Upgraded {
    pub io: WebSocketIo,
    /// Parsed Cookie header values; later duplicate names overwrite earlier
    /// values, matching upstream `r.Cookies()` loop assignment.
    pub cookies: HashMap<String, String>,
}

/// Perform the WebSocket HTTP upgrade and start the frame pumps.
///
/// The supplied reader/writer are separate halves of the same transport
/// (plain TCP or TLS). Handshake failures are written as HTTP error responses
/// where possible and returned as I/O errors.
pub async fn upgrade(
    read: BoxedRead,
    write: BoxedWrite,
    options: UpgradeOptions,
) -> io::Result<Upgraded> {
    let mut read = read;
    let mut write = write;
    let handshake = handshake(&mut read, &mut write, &options);
    let (expect_mask, _no_masking, cookies, compress) = if options.handshake_timeout.is_zero() {
        handshake.await?
    } else {
        match tokio::time::timeout(options.handshake_timeout, handshake).await {
            Ok(result) => result?,
            Err(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "websocket handshake timed out",
                ));
            }
        }
    };

    let (inbound_reader, mut inbound_writer) = tokio::io::duplex(INBOUND_DUPLEX_BUFFER);
    let (mut outbound_reader, outbound_writer) = tokio::io::duplex(OUTBOUND_DUPLEX_BUFFER);
    let (control_tx, mut control_rx) = mpsc::unbounded_channel::<ControlFrame>();
    let (stop_tx, mut stop_rx) = mpsc::channel::<()>(1);
    let max_payload = options.max_payload;

    tokio::spawn(async move {
        let result = tokio::select! {
            biased;
            _ = stop_rx.recv() => None,
            result = read_frames(
                &mut read,
                &mut inbound_writer,
                &control_tx,
                expect_mask,
                compress,
                max_payload,
            ) => Some(result),
        };
        if let Some(Err(error)) = result {
            if error.kind() == io::ErrorKind::InvalidData {
                let _ = control_tx.send(ControlFrame::Close(Some((
                    1002,
                    error.to_string().into_bytes(),
                ))));
            } else if !matches!(
                error.kind(),
                io::ErrorKind::UnexpectedEof | io::ErrorKind::BrokenPipe
            ) {
                let _ = control_tx.send(ControlFrame::Close(Some((
                    1011,
                    error.to_string().into_bytes(),
                ))));
            }
        }
        let _ = inbound_writer.shutdown().await;
    });

    tokio::spawn(async move {
        let mut buffer = [0u8; 16 * 1024];
        let mut control_closed = false;
        loop {
            tokio::select! {
                biased;
                control = control_rx.recv(), if !control_closed => {
                    match control {
                        Some(ControlFrame::Pong(payload)) => {
                            if write_control_frame(&mut write, 0xA, &payload).await.is_err() {
                                break;
                            }
                        }
                        Some(ControlFrame::Close(Some((code, body)))) => {
                            let _ = write_close_frame(&mut write, code, &body).await;
                            break;
                        }
                        Some(ControlFrame::Close(None)) => {
                            break;
                        }
                        None => control_closed = true,
                    }
                }
                read = outbound_reader.read(&mut buffer) => {
                    match read {
                        Ok(0) => {
                            let _ = write_close_frame(&mut write, 1000, b"").await;
                            break;
                        }
                        Ok(n) => {
                            if write_data_frame(&mut write, &buffer[..n], compress).await.is_err() {
                                break;
                            }
                        }
                        Err(_) => break,
                    }
                }
            }
        }
        let _ = write.flush().await;
        let _ = write.shutdown().await;
    });

    Ok(Upgraded {
        io: WebSocketIo {
            read: inbound_reader,
            write: outbound_writer,
            _stop_reader: stop_tx,
        },
        cookies,
    })
}

fn ws_accept_key(key: &str) -> String {
    let mut hasher = Sha1::new();
    hasher.update(key.as_bytes());
    hasher.update(WS_GUID.as_bytes());
    BASE64_STANDARD.encode(hasher.finalize())
}

async fn handshake(
    read: &mut BoxedRead,
    write: &mut BoxedWrite,
    options: &UpgradeOptions,
) -> io::Result<(bool, bool, HashMap<String, String>, bool)> {
    let (head, extra) = read_request_head(read).await?;
    if extra {
        send_http_error(write, 400).await;
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "websocket handshake error: client sent data before handshake is complete",
        ));
    }
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let target = parts.next().unwrap_or_default();
    let version = parts.next().unwrap_or_default();
    if method.is_empty()
        || !target.starts_with('/')
        || !version.starts_with("HTTP/1.")
        || parts.next().is_some()
    {
        send_http_error(write, 400).await;
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "websocket handshake error: malformed request line",
        ));
    }
    if method != "GET" {
        send_http_error(write, 405).await;
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "websocket handshake error: request method must be GET",
        ));
    }
    let mut headers: Vec<(String, String)> = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let Some((name, value)) = line.split_once(':') else {
            send_http_error(write, 400).await;
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "websocket handshake error: malformed header",
            ));
        };
        headers.push((name.trim().to_ascii_lowercase(), value.trim().to_owned()));
    }
    let header = |name: &str| -> Option<&str> {
        headers
            .iter()
            .find(|(candidate, _)| candidate == name)
            .map(|(_, value)| value.as_str())
    };

    if header("host").is_none_or(str::is_empty) {
        send_http_error(write, 400).await;
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "websocket handshake error: 'Host' missing in request",
        ));
    }
    if !header_contains(&headers, "upgrade", "websocket") {
        send_http_error(write, 400).await;
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "websocket handshake error: invalid value for header 'Upgrade'",
        ));
    }
    if !header_contains(&headers, "connection", "upgrade") {
        send_http_error(write, 400).await;
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "websocket handshake error: invalid value for header 'Connection'",
        ));
    }
    let key = header("sec-websocket-key").unwrap_or_default();
    if key.is_empty() {
        send_http_error(write, 400).await;
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "websocket handshake error: key missing",
        ));
    }
    let decoded = BASE64_STANDARD.decode(key).ok();
    if decoded.as_ref().is_none_or(|bytes| bytes.len() != 16) {
        send_http_error(write, 400).await;
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "websocket handshake error: invalid websocket key",
        ));
    }
    if !header_contains(&headers, "sec-websocket-version", "13") {
        send_http_error(write, 400).await;
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "websocket handshake error: invalid version",
        ));
    }
    if let Err(reason) = options.check_origin(&headers) {
        send_http_error(write, 403).await;
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("websocket handshake error: origin not allowed: {reason}"),
        ));
    }

    let no_masking = header("nats-no-masking") == Some("true");
    let compress = options.compression && offers_permessage_deflate(&headers);
    let cookies = parse_cookies(&headers);
    let accept = ws_accept_key(key);
    let mut response = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n"
    );
    if compress {
        response.push_str(
            "Sec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; client_no_context_takeover\r\n",
        );
    }
    if no_masking {
        response.push_str("Nats-No-Masking: true\r\n");
    }
    for (name, value) in &options.response_headers {
        response.push_str(&format!("{name}: {value}\r\n"));
    }
    response.push_str("\r\n");
    write.write_all(response.as_bytes()).await?;
    write.flush().await?;
    Ok((!no_masking, no_masking, cookies, compress))
}

fn offers_permessage_deflate(headers: &[(String, String)]) -> bool {
    headers
        .iter()
        .filter(|(name, _)| name == "sec-websocket-extensions")
        .flat_map(|(_, value)| value.split(','))
        .any(|extension| {
            extension
                .split(';')
                .next()
                .is_some_and(|name| name.trim().eq_ignore_ascii_case("permessage-deflate"))
        })
}

fn parse_cookies(headers: &[(String, String)]) -> HashMap<String, String> {
    let mut cookies = HashMap::new();
    for (_, value) in headers.iter().filter(|(name, _)| name == "cookie") {
        for pair in value.split(';') {
            let Some((name, value)) = pair.split_once('=') else {
                continue;
            };
            let name = name.trim();
            let value = value.trim();
            if name.is_empty() {
                continue;
            }
            let value = value
                .strip_prefix('"')
                .and_then(|value| value.strip_suffix('"'))
                .unwrap_or(value);
            cookies.insert(name.to_owned(), value.to_owned());
        }
    }
    cookies
}

async fn read_request_head(read: &mut BoxedRead) -> io::Result<(String, bool)> {
    let mut buffer = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    loop {
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            let end = position + 4;
            let extra = buffer.len() > end;
            let head = String::from_utf8(buffer[..position].to_vec()).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "websocket handshake error: request headers are not UTF-8",
                )
            })?;
            return Ok((head, extra));
        }
        if buffer.len() >= MAX_HANDSHAKE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "websocket handshake error: request headers too large",
            ));
        }
        let read = read.read(&mut chunk).await?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "websocket handshake error: connection closed before request headers",
            ));
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

fn header_contains(headers: &[(String, String)], name: &str, value: &str) -> bool {
    headers
        .iter()
        .filter(|(candidate, _)| candidate == name)
        .flat_map(|(_, header)| header.split(','))
        .any(|token| token.trim().eq_ignore_ascii_case(value))
}

async fn send_http_error(write: &mut BoxedWrite, status: u16) {
    let text = match status {
        400 => "Bad Request",
        405 => "Method Not Allowed",
        403 => "Forbidden",
        _ => "Internal Server Error",
    };
    let body = format!("{text}\n");
    let response = format!(
        "HTTP/1.1 {status} {text}\r\nSec-Websocket-Version: 13\r\nContent-Type: text/plain; charset=utf-8\r\nX-Content-Type-Options: nosniff\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let _ = write.write_all(response.as_bytes()).await;
    let _ = write.shutdown().await;
}

fn protocol_error(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn valid_close_status(code: u16) -> bool {
    !matches!(code, 1004 | 1005 | 1006 | 1015)
        && (1000..5000).contains(&code)
        && !(1016..=2999).contains(&code)
}

async fn read_frames(
    read: &mut BoxedRead,
    inbound: &mut DuplexStream,
    control: &mpsc::UnboundedSender<ControlFrame>,
    expect_mask: bool,
    compress: bool,
    max_payload: usize,
) -> io::Result<()> {
    let mut fragmented = false;
    let mut compressed_message = false;
    let mut compressed_buffer = Vec::new();
    let compressed_limit = max_payload
        .saturating_mul(8)
        .min(MAX_FRAME_PAYLOAD as usize)
        .max(1);
    loop {
        let mut header = [0u8; 2];
        read.read_exact(&mut header).await?;
        let final_frame = header[0] & 0x80 != 0;
        let rsv = header[0] & 0x70;
        let opcode = header[0] & 0x0F;
        if rsv & 0x30 != 0 {
            return Err(protocol_error("RSV2 and RSV3 must be clear"));
        }
        let rsv1 = rsv & 0x40 != 0;
        if rsv1 && !compress {
            return Err(protocol_error(
                "compressed frame received without negotiated permessage-deflate",
            ));
        }
        let masked = header[1] & 0x80 != 0;
        if expect_mask && !masked {
            return Err(protocol_error("mask bit missing"));
        }
        let length_code = header[1] & 0x7F;
        let is_control = matches!(opcode, 0x8..=0xA);
        if is_control {
            if rsv1 {
                return Err(protocol_error("control frame must not be compressed"));
            }
            if !final_frame {
                return Err(protocol_error("control frame does not have final bit set"));
            }
            if length_code > 125 {
                return Err(protocol_error(
                    "control frame length bigger than maximum allowed of 125 bytes",
                ));
            }
        }
        let length = match length_code {
            126 => {
                let mut extended = [0u8; 2];
                read.read_exact(&mut extended).await?;
                u64::from(u16::from_be_bytes(extended))
            }
            127 => {
                let mut extended = [0u8; 8];
                read.read_exact(&mut extended).await?;
                let value = u64::from_be_bytes(extended);
                if value & (1 << 63) != 0 {
                    return Err(protocol_error("invalid 64-bit payload length"));
                }
                value
            }
            value => u64::from(value),
        };
        if is_control && length > 125 {
            return Err(protocol_error(
                "control frame length bigger than maximum allowed of 125 bytes",
            ));
        }
        if !is_control && length > MAX_FRAME_PAYLOAD {
            return Err(protocol_error("websocket frame payload too large"));
        }
        let mut mask_key = [0u8; 4];
        if masked && expect_mask {
            read.read_exact(&mut mask_key).await?;
        }

        match opcode {
            0x0 => {
                if !fragmented {
                    return Err(protocol_error("invalid continuation frame"));
                }
                if rsv1 {
                    return Err(protocol_error("invalid continuation frame"));
                }
                if final_frame {
                    fragmented = false;
                }
            }
            0x1 | 0x2 => {
                if fragmented {
                    return Err(protocol_error(
                        "new message started before final frame for previous message was received",
                    ));
                }
                if !final_frame {
                    fragmented = true;
                }
                compressed_message = rsv1;
                compressed_buffer.clear();
            }
            0x8..=0xA => {}
            other => return Err(protocol_error(format!("unknown opcode {other}"))),
        }

        if is_control {
            let mut payload = vec![0u8; length as usize];
            read.read_exact(&mut payload).await?;
            if masked && expect_mask {
                unmask(&mut payload, &mask_key, 0);
            }
            match opcode {
                0x9 => {
                    let _ = control.send(ControlFrame::Pong(payload));
                }
                0xA => {}
                0x8 => {
                    if payload.len() == 1 {
                        return Err(protocol_error("close frame payload cannot be 1 byte"));
                    }
                    if payload.is_empty() {
                        let _ = control.send(ControlFrame::Close(None));
                        return Ok(());
                    }
                    let status = u16::from_be_bytes([payload[0], payload[1]]);
                    if !valid_close_status(status) {
                        return Err(protocol_error(format!(
                            "invalid close status code {status}"
                        )));
                    }
                    let body = &payload[2..];
                    if std::str::from_utf8(body).is_err() {
                        let _ = control.send(ControlFrame::Close(Some((
                            1007,
                            b"invalid utf8 body in close frame".to_vec(),
                        ))));
                    } else {
                        let _ = control.send(ControlFrame::Close(Some((status, body.to_vec()))));
                    }
                    return Ok(());
                }
                _ => {}
            }
            continue;
        }

        let mut remaining = length;
        let mut mask_offset = 0usize;
        let mut chunk = [0u8; 16 * 1024];
        if compressed_message {
            while remaining > 0 {
                let wanted =
                    usize::try_from(remaining.min(chunk.len() as u64)).unwrap_or(chunk.len());
                read.read_exact(&mut chunk[..wanted]).await?;
                if masked && expect_mask {
                    unmask(&mut chunk[..wanted], &mask_key, mask_offset);
                    mask_offset = (mask_offset + wanted) % 4;
                }
                if compressed_buffer.len().saturating_add(wanted) > compressed_limit {
                    return Err(protocol_error("compressed websocket message too large"));
                }
                compressed_buffer.extend_from_slice(&chunk[..wanted]);
                remaining -= wanted as u64;
            }
            if final_frame {
                let decompressed = inflate_message(&compressed_buffer, max_payload)?;
                if inbound.write_all(&decompressed).await.is_err() {
                    return Ok(());
                }
                compressed_buffer.clear();
                compressed_message = false;
            }
        } else {
            while remaining > 0 {
                let wanted =
                    usize::try_from(remaining.min(chunk.len() as u64)).unwrap_or(chunk.len());
                read.read_exact(&mut chunk[..wanted]).await?;
                if masked && expect_mask {
                    unmask(&mut chunk[..wanted], &mask_key, mask_offset);
                    mask_offset = (mask_offset + wanted) % 4;
                }
                if inbound.write_all(&chunk[..wanted]).await.is_err() {
                    return Ok(());
                }
                remaining -= wanted as u64;
            }
        }
    }
}

fn deflate_message(payload: &[u8]) -> io::Result<Vec<u8>> {
    let mut encoder = DeflateEncoder::new(Vec::new(), FlateCompression::fast());
    encoder.write_all(payload)?;
    encoder.flush()?;
    let mut output = encoder.get_ref().clone();
    drop(encoder);
    if output.len() >= 4 && output[output.len() - 4..] == [0x00, 0x00, 0xff, 0xff] {
        output.truncate(output.len() - 4);
    }
    Ok(output)
}

fn inflate_message(compressed: &[u8], limit: usize) -> io::Result<Vec<u8>> {
    let mut data = Vec::with_capacity(compressed.len() + COMPRESS_LAST_BLOCK.len());
    data.extend_from_slice(compressed);
    data.extend_from_slice(&COMPRESS_LAST_BLOCK);
    let decoder = DeflateDecoder::new(data.as_slice());
    let mut output = Vec::new();
    let mut limited = decoder.take(limit.saturating_add(1) as u64);
    limited.read_to_end(&mut output)?;
    if output.len() > limit {
        return Err(protocol_error(
            "decompressed websocket message exceeds max payload",
        ));
    }
    Ok(output)
}

fn unmask(buffer: &mut [u8], key: &[u8; 4], offset: usize) {
    for (index, byte) in buffer.iter_mut().enumerate() {
        *byte ^= key[(index + offset) % 4];
    }
}

async fn write_data_frame(
    write: &mut BoxedWrite,
    payload: &[u8],
    compress: bool,
) -> io::Result<()> {
    if compress && payload.len() > WS_COMPRESS_THRESHOLD {
        let compressed = deflate_message(payload)?;
        write_frame_header(write, 0x40 | 0x2, compressed.len() as u64).await?;
        write.write_all(&compressed).await?;
    } else {
        write_frame_header(write, 0x2, payload.len() as u64).await?;
        write.write_all(payload).await?;
    }
    Ok(())
}

async fn write_control_frame(write: &mut BoxedWrite, opcode: u8, payload: &[u8]) -> io::Result<()> {
    if payload.len() > 125 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "websocket control payload too large",
        ));
    }
    write_frame_header(write, opcode, payload.len() as u64).await?;
    write.write_all(payload).await?;
    Ok(())
}

async fn write_close_frame(write: &mut BoxedWrite, status: u16, body: &[u8]) -> io::Result<()> {
    let body = if body.len() > 123 {
        let mut truncated = body[..120].to_vec();
        truncated.extend_from_slice(b"...");
        truncated
    } else {
        body.to_vec()
    };
    let mut payload = Vec::with_capacity(2 + body.len());
    payload.extend_from_slice(&status.to_be_bytes());
    payload.extend_from_slice(&body);
    write_control_frame(write, 0x8, &payload).await
}

async fn write_frame_header(write: &mut BoxedWrite, opcode: u8, length: u64) -> io::Result<()> {
    let mut header = Vec::with_capacity(10);
    header.push(0x80 | opcode);
    if length < 126 {
        header.push(length as u8);
    } else if length <= u64::from(u16::MAX) {
        header.push(126);
        header.extend_from_slice(&(length as u16).to_be_bytes());
    } else {
        header.push(127);
        header.extend_from_slice(&length.to_be_bytes());
    }
    write.write_all(&header).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc6455_accept_key_example() {
        assert_eq!(
            ws_accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }

    #[test]
    fn close_status_validation_matches_rfc_reserved_codes() {
        for code in [
            1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011, 1012, 3000, 4999,
        ] {
            assert!(valid_close_status(code), "{code}");
        }
        for code in [0, 999, 1004, 1005, 1006, 1015, 1016, 2999, 5000] {
            assert!(!valid_close_status(code), "{code}");
        }
    }

    fn headers(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn origin_parsing_and_same_origin_matching_follow_url_rules() {
        assert_eq!(
            parse_origin_url("HTTP://Example.COM:80/path?q=1").unwrap(),
            Origin {
                https: false,
                host: "example.com".into(),
                port: 80
            }
        );
        assert_eq!(
            parse_origin_url("https://[::1]:8443").unwrap(),
            Origin {
                https: true,
                host: "::1".into(),
                port: 8443
            }
        );
        assert_eq!(
            parse_host_header("127.0.0.1:4222", false).unwrap(),
            Origin {
                https: false,
                host: "127.0.0.1".into(),
                port: 4222
            }
        );
        for invalid in [
            "ftp://example.com",
            "example.com",
            "http://",
            "http://example.com:0",
            "http://example.com:not-a-port",
            "http://[::1",
        ] {
            assert!(parse_origin_url(invalid).is_err(), "{invalid}");
        }

        let options = UpgradeOptions {
            same_origin: true,
            ..UpgradeOptions::default()
        };
        assert!(
            options
                .check_origin(&headers(&[
                    ("host", "127.0.0.1:4222"),
                    ("origin", "http://127.0.0.1:4222"),
                ]))
                .is_ok()
        );
        assert!(
            options
                .check_origin(&headers(&[
                    ("host", "127.0.0.1:4222"),
                    ("origin", "http://127.0.0.1:4223"),
                ]))
                .is_err()
        );
        assert!(
            options
                .check_origin(&headers(&[("host", "127.0.0.1:4222")]))
                .is_ok()
        );
    }

    #[test]
    fn allowed_origins_require_scheme_host_and_port_membership() {
        let options = UpgradeOptions {
            allowed_origins: vec![parse_origin_url("http://allowed.example").unwrap()],
            ..UpgradeOptions::default()
        };
        let check = |origin: &str| {
            options.check_origin(&headers(&[("host", "127.0.0.1:4222"), ("origin", origin)]))
        };
        assert!(check("http://allowed.example").is_ok());
        assert!(check("http://ALLOWED.example:80").is_ok());
        assert!(check("https://allowed.example").is_err());
        assert!(check("http://allowed.example:8080").is_err());
        assert!(check("http://evil.example").is_err());
        assert!(
            options
                .check_origin(&headers(&[("host", "127.0.0.1:4222")]))
                .is_ok()
        );
    }

    #[test]
    fn websocket_header_validation_rejects_reserved_and_injection_headers() {
        let validate = |name: &str, value: &str| {
            validate_websocket_options(&WebsocketConfig {
                headers: vec![(name.to_owned(), value.to_owned())],
                ..WebsocketConfig::default()
            })
        };
        assert!(validate("X-Custom", "value").is_ok());
        assert!(validate("Connection", "close").is_err());
        assert!(validate("Nats-No-Masking", "true").is_err());
        assert!(validate("Sec-WebSocket-Extensions", "x").is_err());
        assert!(validate("X-Custom", "bad\r\nvalue").is_err());
        assert!(validate("Bad Header", "value").is_err());
    }

    #[test]
    fn permessage_deflate_offer_detection_and_roundtrip() {
        assert!(offers_permessage_deflate(&headers(&[(
            "sec-websocket-extensions",
            "x-custom, permessage-deflate; client_max_window_bits"
        )])));
        assert!(!offers_permessage_deflate(&headers(&[(
            "sec-websocket-extensions",
            "x-custom"
        )])));
        assert!(!offers_permessage_deflate(&headers(&[(
            "sec-websocket-extensions",
            "x-permessage-deflate"
        )])));

        let payload = vec![0x5Au8; 4096];
        let compressed = deflate_message(&payload).unwrap();
        assert!(compressed.len() < payload.len());
        assert_eq!(
            inflate_message(&compressed, payload.len()).unwrap(),
            payload
        );
        assert!(inflate_message(&compressed, payload.len() - 1).is_err());
    }
}
