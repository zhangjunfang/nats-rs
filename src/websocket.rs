//! Minimal RFC 6455 WebSocket transport for NATS client connections.
//!
//! The implementation covers the upstream v2.15.4 default WebSocket data
//! path: the HTTP upgrade handshake (including `Nats-No-Masking`), masked
//! client frames, fragmented data messages, Ping/Pong/Close control frames
//! and unmasked binary server frames. `permessage-deflate` and origin/filter
//! configuration are validated by the server options layer and are not
//! negotiated here.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use sha1::{Digest, Sha1};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream};
use tokio::sync::mpsc;

pub type BoxedRead = Box<dyn AsyncRead + Send + Unpin>;
pub type BoxedWrite = Box<dyn AsyncWrite + Send + Unpin>;

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_HANDSHAKE_BYTES: usize = 64 * 1024;
const MAX_FRAME_PAYLOAD: u64 = 64 * 1024 * 1024;
const INBOUND_DUPLEX_BUFFER: usize = 64 * 1024;
const OUTBOUND_DUPLEX_BUFFER: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, Default)]
pub struct UpgradeOptions {
    /// Zero means no explicit upgrade deadline, matching upstream.
    pub handshake_timeout: Duration,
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
    let handshake = handshake(&mut read, &mut write);
    let (expect_mask, _no_masking) = if options.handshake_timeout.is_zero() {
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

    tokio::spawn(async move {
        let result = tokio::select! {
            biased;
            _ = stop_rx.recv() => None,
            result = read_frames(&mut read, &mut inbound_writer, &control_tx, expect_mask) => Some(result),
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
                            if write_data_frame(&mut write, &buffer[..n]).await.is_err() {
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
    })
}

fn ws_accept_key(key: &str) -> String {
    let mut hasher = Sha1::new();
    hasher.update(key.as_bytes());
    hasher.update(WS_GUID.as_bytes());
    BASE64_STANDARD.encode(hasher.finalize())
}

async fn handshake(read: &mut BoxedRead, write: &mut BoxedWrite) -> io::Result<(bool, bool)> {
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

    // Compression is never negotiated by this implementation. A client offer
    // is valid and simply declined; the server rejects enabling it in config.
    let no_masking = header("nats-no-masking") == Some("true");
    let accept = ws_accept_key(key);
    let mut response = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n"
    );
    if no_masking {
        response.push_str("Nats-No-Masking: true\r\n");
    }
    response.push_str("\r\n");
    write.write_all(response.as_bytes()).await?;
    write.flush().await?;
    Ok((!no_masking, no_masking))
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
        "HTTP/1.1 {status} {text}\r\nSec-Websocket-Version: 13\r\nContent-Type: text/plain; charset=utf-8\r\nX-Content-Type-Options: nosniff\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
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
) -> io::Result<()> {
    let mut fragmented = false;
    loop {
        let mut header = [0u8; 2];
        read.read_exact(&mut header).await?;
        let final_frame = header[0] & 0x80 != 0;
        let rsv = header[0] & 0x70;
        let opcode = header[0] & 0x0F;
        if rsv & 0x30 != 0 {
            return Err(protocol_error("RSV2 and RSV3 must be clear"));
        }
        if rsv & 0x40 != 0 {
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
        while remaining > 0 {
            let wanted = usize::try_from(remaining.min(chunk.len() as u64)).unwrap_or(chunk.len());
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

fn unmask(buffer: &mut [u8], key: &[u8; 4], offset: usize) {
    for (index, byte) in buffer.iter_mut().enumerate() {
        *byte ^= key[(index + offset) % 4];
    }
}

async fn write_data_frame(write: &mut BoxedWrite, payload: &[u8]) -> io::Result<()> {
    write_frame_header(write, 0x2, payload.len() as u64).await?;
    write.write_all(payload).await?;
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
}
