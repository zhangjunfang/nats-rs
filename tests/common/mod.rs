#![allow(dead_code)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use nats_rs::{RunningServer, Server, ServerConfig};
use serde_json::Value;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

#[derive(Debug, PartialEq, Eq)]
pub enum Frame {
    Ok,
    Pong,
    Ping,
    Error(String),
    Info(Value),
    Msg {
        subject: String,
        sid: String,
        reply: Option<String>,
        payload: Vec<u8>,
    },
    Hmsg {
        subject: String,
        sid: String,
        reply: Option<String>,
        headers: Vec<u8>,
        payload: Vec<u8>,
    },
}

#[derive(Debug)]
pub enum ReadError {
    Timeout,
    Eof,
    Io(std::io::Error),
}

pub struct TestServer {
    addr: SocketAddr,
    server: RunningServer,
}

impl TestServer {
    pub async fn start() -> Self {
        Self::with_config(ServerConfig {
            addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: 0,
            server_name: Some("nats-rs-test".to_owned()),
            ..ServerConfig::default()
        })
        .await
    }

    pub async fn with_config(config: ServerConfig) -> Self {
        let server = Server::start(config).await.expect("server starts");
        let addr = server.local_addr();
        Self { addr, server }
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn monitor_addr(&self) -> Option<SocketAddr> {
        self.server.monitor_addr()
    }

    pub async fn shutdown(self) {
        self.server.shutdown().await;
    }
}

pub struct Client {
    pub reader: BufReader<OwnedReadHalf>,
    pub writer: OwnedWriteHalf,
}

impl Client {
    pub async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.expect("connect");
        stream.set_nodelay(true).unwrap();
        let (read, write) = stream.into_split();
        Self {
            reader: BufReader::new(read),
            writer: write,
        }
    }

    pub async fn connect_and_read_info(addr: SocketAddr) -> (Self, Value) {
        let mut client = Self::connect(addr).await;
        let info = match client.read_frame().await {
            Frame::Info(info) => info,
            other => panic!("expected initial INFO, got {other:?}"),
        };
        (client, info)
    }

    pub async fn send(&mut self, bytes: &[u8]) {
        self.writer.write_all(bytes).await.expect("write");
        self.writer.flush().await.expect("flush");
    }

    pub async fn send_text(&mut self, text: &str) {
        self.send(text.as_bytes()).await;
    }

    pub async fn read_frame_timeout(&mut self, timeout: Duration) -> Result<Frame, ReadError> {
        read_frame(&mut self.reader, timeout).await
    }

    pub async fn read_frame(&mut self) -> Frame {
        match self.read_frame_timeout(Duration::from_secs(2)).await {
            Ok(frame) => frame,
            Err(error) => panic!("failed to read frame: {error:?}"),
        }
    }

    pub async fn expect_silence(&mut self, timeout: Duration) -> bool {
        match self.read_frame_timeout(timeout).await {
            Err(ReadError::Timeout) => true,
            other => panic!("expected silence, observed {other:?}"),
        }
    }

    pub async fn expect_eof(&mut self) {
        let mut line = Vec::new();
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            self.reader.read_until(b'\n', &mut line),
        )
        .await
        .expect("EOF before timeout");
        match result {
            Ok(0) => {}
            Ok(count) => panic!("expected EOF, got {count} bytes: {:?}", line),
            Err(error) => panic!("expected EOF, got IO error: {error}"),
        }
    }

    pub async fn collect_frames(&mut self, quiet: Duration, overall: Duration) -> Vec<Frame> {
        let mut frames = Vec::new();
        let deadline = tokio::time::Instant::now() + overall;
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                break;
            }
            match self.read_frame_timeout(quiet.min(left)).await {
                Ok(frame) => frames.push(frame),
                Err(ReadError::Timeout) => break,
                Err(other) => panic!("unexpected read failure while collecting: {other:?}"),
            }
        }
        frames
    }

    /// Round-trip a PING after prior commands so tests know those commands
    /// were processed before another connection publishes. Any immediately
    /// following async INFO is consumed into the returned frames too.
    pub async fn barrier(&mut self) -> Vec<Frame> {
        self.send_text("PING\r\n").await;
        let mut frames = Vec::new();
        loop {
            let frame = self.read_frame().await;
            let done = matches!(frame, Frame::Pong);
            frames.push(frame);
            if done {
                break;
            }
        }
        while let Ok(frame) = self.read_frame_timeout(Duration::from_millis(15)).await {
            frames.push(frame);
        }
        frames
    }
}

pub async fn read_frame<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    timeout: Duration,
) -> Result<Frame, ReadError> {
    let mut line = Vec::new();
    let count = tokio::time::timeout(timeout, reader.read_until(b'\n', &mut line))
        .await
        .map_err(|_| ReadError::Timeout)?
        .map_err(ReadError::Io)?;
    if count == 0 {
        return Err(ReadError::Eof);
    }
    while matches!(line.last(), Some(b'\n' | b'\r')) {
        line.pop();
    }
    let text = std::str::from_utf8(&line).expect("protocol line is UTF-8");
    if text == "+OK" {
        return Ok(Frame::Ok);
    }
    if text == "PONG" {
        return Ok(Frame::Pong);
    }
    if text == "PING" {
        return Ok(Frame::Ping);
    }
    if let Some(message) = text
        .strip_prefix("-ERR '")
        .and_then(|rest| rest.strip_suffix('\''))
    {
        return Ok(Frame::Error(message.to_owned()));
    }
    if let Some(json) = text.strip_prefix("INFO ") {
        let value: Value = serde_json::from_str(json.trim_end())
            .unwrap_or_else(|error| panic!("invalid INFO JSON {json:?}: {error}"));
        return Ok(Frame::Info(value));
    }
    if text.starts_with("MSG ") {
        let args: Vec<&str> = text.split_ascii_whitespace().collect();
        let (subject, sid, reply, size) = match args.as_slice() {
            ["MSG", subject, sid, size] => (*subject, *sid, None, size.parse::<usize>().unwrap()),
            ["MSG", subject, sid, reply, size] => {
                (*subject, *sid, Some(*reply), size.parse::<usize>().unwrap())
            }
            _ => panic!("unexpected MSG header line: {text:?}"),
        };
        let payload = read_exact_bytes(reader, size, timeout).await?;
        read_crlf(reader, timeout).await?;
        return Ok(Frame::Msg {
            subject: subject.to_owned(),
            sid: sid.to_owned(),
            reply: reply.map(str::to_owned),
            payload,
        });
    }
    if text.starts_with("HMSG ") {
        let args: Vec<&str> = text.split_ascii_whitespace().collect();
        let (subject, sid, reply, header_len, total_len) = match args.as_slice() {
            ["HMSG", subject, sid, header_len, total_len] => (
                *subject,
                *sid,
                None,
                header_len.parse::<usize>().unwrap(),
                total_len.parse::<usize>().unwrap(),
            ),
            ["HMSG", subject, sid, reply, header_len, total_len] => (
                *subject,
                *sid,
                Some(*reply),
                header_len.parse::<usize>().unwrap(),
                total_len.parse::<usize>().unwrap(),
            ),
            _ => panic!("unexpected HMSG header line: {text:?}"),
        };
        let data = read_exact_bytes(reader, total_len, timeout).await?;
        read_crlf(reader, timeout).await?;
        assert!(header_len <= total_len);
        return Ok(Frame::Hmsg {
            subject: subject.to_owned(),
            sid: sid.to_owned(),
            reply: reply.map(str::to_owned),
            headers: data[..header_len].to_vec(),
            payload: data[header_len..].to_vec(),
        });
    }
    panic!("unrecognised protocol line: {text:?}");
}

async fn read_exact_bytes<R: AsyncRead + Unpin>(
    reader: &mut R,
    size: usize,
    timeout: Duration,
) -> Result<Vec<u8>, ReadError> {
    let mut bytes = vec![0u8; size];
    tokio::time::timeout(timeout, reader.read_exact(&mut bytes))
        .await
        .map_err(|_| ReadError::Timeout)?
        .map_err(ReadError::Io)?;
    Ok(bytes)
}

async fn read_crlf<R: AsyncRead + Unpin>(
    reader: &mut R,
    timeout: Duration,
) -> Result<(), ReadError> {
    let mut end = [0u8; 2];
    tokio::time::timeout(timeout, reader.read_exact(&mut end))
        .await
        .map_err(|_| ReadError::Timeout)?
        .map_err(ReadError::Io)?;
    assert_eq!(&end, b"\r\n", "payload terminator");
    Ok(())
}

pub async fn connect_quiet(client: &mut Client, extra: &str) {
    client
        .send_text(&format!(
            "CONNECT {{\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0,\"echo\":true{extra}}}\r\n"
        ))
        .await;
}
