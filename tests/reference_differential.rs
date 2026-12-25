//! Rust-language external differential harness (initial migration slice).
//!
//! Runs the same raw NATS pull/NAK/ACK workload against the official
//! nats-server v2.15.4 binary and the release candidate, then compares the
//! normalized `/jsz?consumers=1` transcript. The test is intentionally inert
//! during ordinary `cargo test`; clean-test supplies both binary paths.

use futures_util::StreamExt;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind free port")
        .local_addr()
        .expect("local addr")
        .port()
}

fn connect_with_timeout(port: u16) -> TcpStream {
    let address = format!("127.0.0.1:{port}").parse().expect("socket address");
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        match TcpStream::connect_timeout(&address, Duration::from_millis(200)) {
            Ok(stream) => return stream,
            Err(error) if Instant::now() < deadline => {
                let _ = error;
                std::thread::sleep(Duration::from_millis(40));
            }
            Err(error) => panic!("port {port} did not become ready: {error}"),
        }
    }
}

fn http_json(port: u16, path: &str) -> Value {
    let mut stream = connect_with_timeout(port);
    stream
        .set_read_timeout(Some(Duration::from_secs(4)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    stream.flush().unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .expect("HTTP response has headers and body");
    assert!(
        headers.starts_with("HTTP/1.1 200"),
        "GET {path} status was not 200: {headers}"
    );
    let body = if headers
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        decode_chunked(body)
    } else {
        body.to_owned()
    };
    serde_json::from_str(&body).unwrap_or_else(|error| panic!("GET {path} invalid JSON: {error}"))
}

fn decode_chunked(body: &str) -> String {
    let mut output = Vec::new();
    let mut rest = body;
    loop {
        let (size_line, after_size) = rest
            .split_once("\r\n")
            .expect("chunk size followed by CRLF");
        let size = usize::from_str_radix(size_line.split(';').next().unwrap().trim(), 16)
            .unwrap_or_else(|_| panic!("invalid HTTP chunk size {size_line:?}"));
        if size == 0 {
            break;
        }
        let bytes = after_size.as_bytes();
        assert!(bytes.len() >= size + 2, "truncated HTTP chunk");
        output.extend_from_slice(&bytes[..size]);
        rest = &after_size[size..];
        rest = rest
            .strip_prefix("\r\n")
            .expect("chunk payload followed by CRLF");
    }
    String::from_utf8(output).expect("chunked JSON must be UTF-8")
}

fn looks_like_timestamp(text: &str) -> bool {
    text.len() >= 20
        && text.ends_with('Z')
        && text.as_bytes().get(4) == Some(&b'-')
        && text.as_bytes().get(10) == Some(&b'T')
}

fn normalize(value: &mut Value, key: &str) {
    match value {
        Value::String(text) => {
            if key == "server_id" {
                *text = "<server_id>".to_owned();
            } else if key == "store_dir" {
                *text = "<store_dir>".to_owned();
            } else if looks_like_timestamp(text) {
                *text = "<timestamp>".to_owned();
            }
        }
        Value::Array(items) => {
            for item in items {
                normalize(item, key);
            }
        }
        Value::Object(map) => {
            for (name, child) in map.iter_mut() {
                normalize(child, name);
            }
            if let Some(Value::Array(imports)) = map.get_mut("imports") {
                imports.sort_by(|left, right| {
                    let left_key = (
                        left.get("to").and_then(Value::as_str).unwrap_or(""),
                        left.get("subject").and_then(Value::as_str).unwrap_or(""),
                    );
                    let right_key = (
                        right.get("to").and_then(Value::as_str).unwrap_or(""),
                        right.get("subject").and_then(Value::as_str).unwrap_or(""),
                    );
                    left_key.cmp(&right_key)
                });
            }
            if let Some(Value::Array(subscriptions)) = map.get_mut("subscriptions_list") {
                for item in subscriptions {
                    let internal = matches!(item.get("cid").and_then(Value::as_u64), Some(3 | 4));
                    if internal {
                        item["cid"] = json!(4);
                    }
                }
            }
            if let Some(Value::String(now)) = map.get_mut("now") {
                *now = "<now>".to_owned();
            }
            if key == "config" && map.contains_key("max_memory") && map.contains_key("max_storage")
            {
                map.insert(
                    "max_memory".to_owned(),
                    Value::String("<machine_max_memory>".to_owned()),
                );
                map.insert(
                    "max_storage".to_owned(),
                    Value::String("<machine_max_storage>".to_owned()),
                );
            }
        }
        _ => {}
    }
}

fn normalize_external_client_cids(events: &mut [Value]) {
    let mut external = BTreeMap::new();
    let mut next_cid = 6u64;
    for subscription in events
        .iter_mut()
        .filter_map(|event| {
            event
                .get_mut("subscriptions_list")
                .and_then(Value::as_array_mut)
        })
        .flatten()
    {
        if let Some(cid) = subscription.get("cid").and_then(Value::as_u64) {
            if cid >= 5 {
                let normalized = *external.entry(cid).or_insert_with(|| {
                    let assigned = next_cid;
                    next_cid = next_cid.saturating_add(1);
                    assigned
                });
                subscription["cid"] = json!(normalized);
            }
        }
    }
}

struct RawClient {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    sid: u64,
}

impl RawClient {
    fn connect(port: u16) -> Self {
        let stream = connect_with_timeout(port);
        stream
            .set_read_timeout(Some(Duration::from_secs(4)))
            .unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut info = String::new();
        reader.read_line(&mut info).unwrap();
        assert!(info.starts_with("INFO "), "expected INFO, got {info:?}");
        let mut writer = stream;
        writer
            .write_all(b"CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\n")
            .unwrap();
        writer.flush().unwrap();
        Self {
            reader,
            writer,
            sid: 0,
        }
    }

    fn read_line(&mut self) -> String {
        let mut line = String::new();
        let read = self.reader.read_line(&mut line).unwrap();
        assert!(read > 0, "unexpected EOF while reading NATS frame");
        line
    }

    fn read_payload(&mut self, length: usize) -> Vec<u8> {
        let mut payload = vec![0u8; length];
        self.reader.read_exact(&mut payload).unwrap();
        let mut crlf = [0u8; 2];
        self.reader.read_exact(&mut crlf).unwrap();
        assert_eq!(&crlf, b"\r\n");
        payload
    }

    fn subscribe_inbox(&mut self) -> (String, u64) {
        self.sid += 1;
        let inbox = format!("_INBOX.rustdiff.{}", self.sid);
        write!(self.writer, "SUB {inbox} {}\r\n", self.sid).unwrap();
        self.writer.flush().unwrap();
        (inbox, self.sid)
    }

    fn request(&mut self, subject: &str, payload: &Value) -> Value {
        let body = serde_json::to_string(payload).unwrap();
        let (inbox, sid) = self.subscribe_inbox();
        write!(
            self.writer,
            "PUB {subject} {inbox} {}\r\n{body}\r\n",
            body.len()
        )
        .unwrap();
        self.writer.flush().unwrap();
        loop {
            let line = self.read_line();
            if !line.starts_with("MSG ") {
                continue;
            }
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts[2] != sid.to_string() {
                continue;
            }
            let length: usize = parts.last().unwrap().parse().unwrap();
            let payload = self.read_payload(length);
            return serde_json::from_slice(&payload).unwrap();
        }
    }

    fn publish(&mut self, subject: &str, payload: &[u8]) {
        write!(self.writer, "PUB {subject} {}\r\n", payload.len()).unwrap();
        self.writer.write_all(payload).unwrap();
        self.writer.write_all(b"\r\nPING\r\n").unwrap();
        self.writer.flush().unwrap();
        loop {
            let line = self.read_line();
            if line.trim_end() == "PONG" {
                return;
            }
            if line.starts_with("PING") {
                self.writer.write_all(b"PONG\r\n").unwrap();
                self.writer.flush().unwrap();
            }
        }
    }

    fn pull_next(&mut self) -> (String, Vec<u8>) {
        let (inbox, sid) = self.subscribe_inbox();
        let body = b"{\"batch\":1}";
        write!(
            self.writer,
            "PUB $JS.API.CONSUMER.MSG.NEXT.ORDERS.C1 {inbox} {}\r\n",
            body.len()
        )
        .unwrap();
        self.writer.write_all(body).unwrap();
        self.writer.write_all(b"\r\n").unwrap();
        self.writer.flush().unwrap();
        loop {
            let line = self.read_line();
            if !line.starts_with("MSG ") {
                continue;
            }
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts[2] != sid.to_string() {
                continue;
            }
            let length: usize = parts.last().unwrap().parse().unwrap();
            let payload = self.read_payload(length);
            return (parts[3].to_owned(), payload);
        }
    }

    fn ack(&mut self, reply: &str) {
        self.publish(reply, b"");
    }

    fn nak(&mut self, reply: &str) {
        self.publish(reply, b"-NAK");
    }
}

fn run_suite(binary: &Path, client_port: u16, monitor_port: u16, store_dir: &Path) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "-n",
            "rustdiff",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    let mut raw = RawClient::connect(client_port);
    connect_with_timeout(monitor_port);
    std::thread::sleep(Duration::from_millis(100));
    let mut events = Vec::new();

    let observed = |monitor_port: u16, path: &str, events: &mut Vec<Value>| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let check_json = |value: &Value, expected_absent_error: bool| {
        if expected_absent_error {
            assert!(
                value.get("error").is_none(),
                "unexpected API error: {value}"
            );
        }
    };

    let created = raw.request(
        "$JS.API.STREAM.CREATE.ORDERS",
        &json!({"name":"ORDERS","subjects":["orders.>"],"storage":"memory"}),
    );
    check_json(&created, true);
    raw.publish("orders.new", b"hello");
    raw.publish("orders.new", b"world!!");
    let consumer = raw.request(
        "$JS.API.CONSUMER.CREATE.ORDERS.C1",
        &json!({
            "stream_name":"ORDERS",
            "config":{"durable_name":"C1","ack_policy":"explicit","filter_subject":"orders.>"}
        }),
    );
    check_json(&consumer, true);

    observed(monitor_port, "/jsz?consumers=1", &mut events);
    let (first_reply, first_payload) = raw.pull_next();
    assert_eq!(first_payload, b"hello");
    assert!(first_reply.starts_with("$JS.ACK.ORDERS.C1."));
    observed(monitor_port, "/jsz?consumers=1", &mut events);

    raw.nak(&first_reply);
    observed(monitor_port, "/jsz?consumers=1", &mut events);
    let (redelivery_reply, redelivery_payload) = raw.pull_next();
    assert_eq!(redelivery_payload, b"hello");
    assert!(redelivery_reply.starts_with("$JS.ACK.ORDERS.C1.2.1.2."));
    observed(monitor_port, "/jsz?consumers=1", &mut events);
    observed(monitor_port, "/jsz?consumers=1&config=1", &mut events);

    raw.ack(&redelivery_reply);
    observed(monitor_port, "/jsz?consumers=1", &mut events);
    let (second_reply, second_payload) = raw.pull_next();
    assert_eq!(second_payload, b"world!!");
    assert!(second_reply.starts_with("$JS.ACK.ORDERS.C1.1.2.3."));
    observed(monitor_port, "/jsz?consumers=1", &mut events);
    raw.ack(&second_reply);
    observed(monitor_port, "/jsz?consumers=1", &mut events);
    observed(
        monitor_port,
        "/jsz?streams=1&consumers=1&config=1",
        &mut events,
    );
    drop(raw);
    std::thread::sleep(Duration::from_millis(120));
    observed(monitor_port, "/jsz?consumers=1", &mut events);
    events
}

fn run_s43_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "-n",
            "rustdiff43",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    let mut raw = RawClient::connect(client_port);
    connect_with_timeout(monitor_port);
    std::thread::sleep(Duration::from_millis(100));
    let mut events = Vec::new();
    let observe = |monitor_port: u16, path: &str, events: &mut Vec<Value>| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };

    let created = raw.request(
        "$JS.API.STREAM.CREATE.ORDERS",
        &json!({"name":"ORDERS","subjects":["orders.>"],"storage":"memory"}),
    );
    assert!(
        created.get("error").is_none(),
        "unexpected API error: {created}"
    );
    raw.publish("orders.new", b"hello");
    raw.publish("orders.new", b"world!!");
    let consumer = raw.request(
        "$JS.API.CONSUMER.CREATE.ORDERS.C1",
        &json!({
            "stream_name":"ORDERS",
            "config":{"durable_name":"C1","ack_policy":"explicit","filter_subject":"orders.>"}
        }),
    );
    assert!(
        consumer.get("error").is_none(),
        "unexpected API error: {consumer}"
    );

    observe(monitor_port, "/jsz?consumers=1", &mut events);
    observe(monitor_port, "/jsz?consumers=1&config=1", &mut events);
    observe(monitor_port, "/jsz?streams=1&consumers=1", &mut events);
    observe(monitor_port, "/jsz?acc=$G&consumers=1", &mut events);
    observe(
        monitor_port,
        "/jsz?consumers=1&offset=0&limit=1",
        &mut events,
    );

    let (first_reply, first_payload) = raw.pull_next();
    assert_eq!(first_payload, b"hello");
    assert!(first_reply.starts_with("$JS.ACK.ORDERS.C1."));
    observe(monitor_port, "/jsz?consumers=1", &mut events);
    raw.ack(&first_reply);
    observe(monitor_port, "/jsz?consumers=1", &mut events);
    observe(monitor_port, "/jsz?consumers=1&config=1", &mut events);

    let (second_reply, second_payload) = raw.pull_next();
    assert_eq!(second_payload, b"world!!");
    assert!(second_reply.starts_with("$JS.ACK.ORDERS.C1."));
    observe(monitor_port, "/jsz?consumers=1", &mut events);
    raw.ack(&second_reply);
    observe(monitor_port, "/jsz?consumers=1", &mut events);
    observe(
        monitor_port,
        "/jsz?streams=1&consumers=1&config=1",
        &mut events,
    );
    drop(raw);
    std::thread::sleep(Duration::from_millis(120));
    observe(monitor_port, "/jsz?consumers=1", &mut events);
    events
}

fn reference_and_candidate() -> Option<(PathBuf, PathBuf)> {
    let Ok(reference) = std::env::var("NATS_RS_REFERENCE_BIN") else {
        eprintln!("skip Rust reference differential: NATS_RS_REFERENCE_BIN is not set");
        return None;
    };
    let Ok(candidate) = std::env::var("NATS_RS_CANDIDATE_BIN") else {
        eprintln!("skip Rust reference differential: NATS_RS_CANDIDATE_BIN is not set");
        return None;
    };
    let reference = PathBuf::from(reference);
    let candidate = PathBuf::from(candidate);
    assert!(
        reference.is_file(),
        "reference binary missing: {}",
        reference.display()
    );
    assert!(
        candidate.is_file(),
        "candidate binary missing: {}",
        candidate.display()
    );
    Some((reference, candidate))
}

fn unique_workspace(tag: &str) -> PathBuf {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "nats-rs-rust-reference-{tag}-{}-{unique}",
        std::process::id()
    ))
}

fn four_ports() -> Vec<u16> {
    let mut ports = Vec::new();
    while ports.len() < 4 {
        let port = free_port();
        if !ports.contains(&port) {
            ports.push(port);
        }
    }
    ports
}

async fn official_publish(
    jetstream: &async_nats::jetstream::Context,
    subject: &str,
    payload: &[u8],
) {
    let ack = jetstream
        .publish(subject.to_owned(), payload.to_vec().into())
        .await
        .expect("official nats.rs JetStream publish request")
        .await
        .expect("official nats.rs JetStream publish ack");
    if std::env::var("NATS_RS_OFFICIAL_DEBUG").is_ok() {
        eprintln!("DEBUG official publish ack {ack:?}");
    }
}

async fn official_pull(
    consumer: &async_nats::jetstream::consumer::PullConsumer,
) -> async_nats::jetstream::Message {
    let mut messages = consumer
        .fetch()
        .max_messages(1)
        .expires(Duration::from_secs(3))
        .messages()
        .await
        .expect("official nats.rs fetch stream");
    let message = tokio::time::timeout(Duration::from_secs(4), messages.next())
        .await
        .expect("official nats.rs fetch timeout")
        .expect("official nats.rs fetch ended without a message")
        .expect("official nats.rs delivered message");
    assert_eq!(message.subject.to_string(), "orders.new");
    message
}

async fn official_pull_any(
    consumer: &async_nats::jetstream::consumer::PullConsumer,
) -> async_nats::jetstream::Message {
    let mut messages = consumer
        .fetch()
        .max_messages(1)
        .expires(Duration::from_secs(3))
        .messages()
        .await
        .expect("official nats.rs any-subject fetch stream");
    tokio::time::timeout(Duration::from_secs(4), messages.next())
        .await
        .expect("official nats.rs any-subject fetch timeout")
        .expect("official nats.rs any-subject fetch ended without a message")
        .expect("official nats.rs any-subject delivered message")
}

async fn official_pull_batch(
    consumer: &async_nats::jetstream::consumer::PullConsumer,
    max_messages: usize,
) -> Vec<async_nats::jetstream::Message> {
    let mut messages = consumer
        .fetch()
        .max_messages(max_messages)
        .expires(Duration::from_secs(3))
        .messages()
        .await
        .expect("official nats.rs batch fetch stream");
    let mut delivered = Vec::with_capacity(max_messages);
    while delivered.len() < max_messages {
        let message = tokio::time::timeout(Duration::from_secs(4), messages.next())
            .await
            .expect("official nats.rs batch fetch timeout")
            .expect("official nats.rs batch fetch ended early")
            .expect("official nats.rs batch delivered message");
        assert_eq!(message.subject.to_string(), "orders.new");
        delivered.push(message);
    }
    delivered
}

async fn official_ack(client: &async_nats::Client, message: &async_nats::jetstream::Message) {
    message.ack().await.unwrap();
    client.flush().await.unwrap();
    // ACK is dispatched asynchronously by the official client; let the
    // server-side ack_floor update become visible before HTTP observations.
    tokio::time::sleep(Duration::from_millis(30)).await;
}

async fn official_nak(client: &async_nats::Client, message: &async_nats::jetstream::Message) {
    message
        .ack_with(async_nats::jetstream::AckKind::Nak(None))
        .await
        .unwrap();
    client.flush().await.unwrap();
}

/// Runs S43 (plain pull/ACK) when `nak_redelivery` is false, or S44
/// (pull -> -NAK -> redelivery -> ACK -> next message -> ACK) when true.
/// All client traffic goes through the official nats-io/nats.rs client.
#[allow(clippy::too_many_arguments)] // Scenario flags select distinct official-client workflows.
async fn run_official_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
    nak_redelivery: bool,
    ack_wait_timeout: bool,
    multi_pending: bool,
    repeated_timeout: bool,
    delayed_nak: bool,
    max_deliver_reached: bool,
    max_deliver_one: bool,
    max_deliver_zero: bool,
    exhausted_ack: bool,
    progress_ack: bool,
    term_ack: bool,
    double_ack: bool,
    double_delayed_nak: bool,
    double_progress_ack: bool,
    double_term_ack: bool,
    max_ack_pending_reached: bool,
    max_ack_pending_zero: bool,
    max_ack_pending_redelivery: bool,
    max_ack_pending_two: bool,
    max_ack_pending_two_redelivery: bool,
    max_ack_pending_refill_batch: bool,
    max_deliver_one_max_ack_one: bool,
    two_exhausted_release: bool,
    two_redelivered_then_exhausted: bool,
    max_deliver_two_max_ack_one: bool,
    max_deliver_zero_max_ack_one: bool,
    max_deliver_zero_max_ack_one_repeated: bool,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "-n",
            if max_deliver_zero_max_ack_one_repeated {
                "official70"
            } else if max_deliver_zero_max_ack_one {
                "official69"
            } else if max_deliver_two_max_ack_one {
                "official68"
            } else if two_redelivered_then_exhausted {
                "official67"
            } else if two_exhausted_release {
                "official66"
            } else if max_deliver_one_max_ack_one {
                "official65"
            } else if max_ack_pending_refill_batch {
                "official64"
            } else if max_ack_pending_two_redelivery {
                "official63"
            } else if max_ack_pending_two {
                "official62"
            } else if max_ack_pending_redelivery {
                "official61"
            } else if max_ack_pending_zero {
                "official60"
            } else if max_ack_pending_reached {
                "official59"
            } else if double_term_ack {
                "official58"
            } else if double_progress_ack {
                "official57"
            } else if double_delayed_nak {
                "official56"
            } else if double_ack {
                "official55"
            } else if term_ack {
                "official54"
            } else if progress_ack {
                "official53"
            } else if exhausted_ack {
                "official52"
            } else if max_deliver_zero {
                "official51"
            } else if max_deliver_one {
                "official50"
            } else if max_deliver_reached {
                "official49"
            } else if delayed_nak {
                "official48"
            } else if repeated_timeout {
                "official47"
            } else if multi_pending {
                "official46"
            } else if ack_wait_timeout {
                "official45"
            } else if nak_redelivery {
                "official44"
            } else {
                "official43"
            },
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create stream");
    official_publish(&jetstream, "orders.new", b"hello").await;
    if std::env::var("NATS_RS_OFFICIAL_DEBUG").is_ok() {
        eprintln!(
            "DEBUG after first official publish {} messages={}",
            binary.display(),
            http_json(monitor_port, "/jsz")["messages"]
        );
    }
    official_publish(&jetstream, "orders.new", b"world!!").await;
    if std::env::var("NATS_RS_OFFICIAL_DEBUG").is_ok() {
        eprintln!(
            "DEBUG after second official publish {} messages={}",
            binary.display(),
            http_json(monitor_port, "/jsz")["messages"]
        );
    }
    if max_ack_pending_two
        || max_ack_pending_two_redelivery
        || max_ack_pending_refill_batch
        || two_exhausted_release
        || two_redelivered_then_exhausted
    {
        official_publish(&jetstream, "orders.new", b"third!!").await;
    }
    let consumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            max_deliver: if max_deliver_zero_max_ack_one || max_deliver_zero_max_ack_one_repeated {
                0
            } else if max_deliver_one_max_ack_one || two_exhausted_release {
                1
            } else if exhausted_ack || two_redelivered_then_exhausted || max_deliver_two_max_ack_one
            {
                2
            } else if max_deliver_zero {
                0
            } else if max_deliver_one {
                1
            } else if max_deliver_reached {
                2
            } else {
                -1
            },
            max_ack_pending: if max_ack_pending_two
                || max_ack_pending_two_redelivery
                || max_ack_pending_refill_batch
                || two_exhausted_release
                || two_redelivered_then_exhausted
            {
                2
            } else if max_deliver_one_max_ack_one
                || max_ack_pending_redelivery
                || max_deliver_two_max_ack_one
                || max_deliver_zero_max_ack_one
                || max_deliver_zero_max_ack_one_repeated
            {
                1
            } else if max_ack_pending_zero {
                0
            } else if max_ack_pending_reached {
                1
            } else {
                1000
            },
            ack_wait: Duration::from_millis(if progress_ack || double_progress_ack {
                // Wide timing window: Progress must be observed after the
                // original ack_wait would expire but before the refreshed one.
                8000
            } else if ack_wait_timeout
                || max_deliver_zero_max_ack_one
                || max_deliver_zero_max_ack_one_repeated
                || two_exhausted_release
                || two_redelivered_then_exhausted
                || max_deliver_two_max_ack_one
                || max_deliver_one_max_ack_one
                || max_ack_pending_two_redelivery
                || max_ack_pending_refill_batch
                || max_ack_pending_redelivery
                || multi_pending
                || repeated_timeout
                || max_deliver_reached
                || max_deliver_one
                || max_deliver_zero
                || exhausted_ack
                || progress_ack
            {
                250
            } else {
                30_000
            }),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create pull consumer");
    if std::env::var("NATS_RS_OFFICIAL_DEBUG").is_ok() {
        let debug = http_json(monitor_port, "/jsz?streams=1&consumers=1&config=1");
        eprintln!(
            "DEBUG official {} messages={} subjects={} consumer_detail={}",
            binary.display(),
            debug["messages"],
            debug["account_details"][0]["stream_detail"][0]["config"]["subjects"],
            debug["account_details"][0]["stream_detail"][0]["consumer_detail"]
        );
    }

    if two_redelivered_then_exhausted {
        observe("/jsz?consumers=1");
        let batch = official_pull_batch(&consumer, 2).await;
        assert_eq!(batch[0].payload.as_ref(), b"hello");
        assert_eq!(batch[1].payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let redelivery = official_pull_batch(&consumer, 2).await;
        assert_eq!(redelivery[0].payload.as_ref(), b"hello");
        assert_eq!(redelivery[1].payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let third = official_pull(&consumer).await;
        assert_eq!(third.payload.as_ref(), b"third!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &third).await;
        observe("/jsz?consumers=1");
    } else if two_exhausted_release {
        observe("/jsz?consumers=1");
        let batch = official_pull_batch(&consumer, 2).await;
        assert_eq!(batch[0].payload.as_ref(), b"hello");
        assert_eq!(batch[1].payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let third = official_pull(&consumer).await;
        assert_eq!(third.payload.as_ref(), b"third!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &third).await;
        observe("/jsz?consumers=1");
    } else if max_deliver_one_max_ack_one {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let next = official_pull(&consumer).await;
        assert_eq!(next.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &next).await;
        observe("/jsz?consumers=1");
    } else if max_ack_pending_refill_batch {
        observe("/jsz?consumers=1");
        let batch = official_pull_batch(&consumer, 2).await;
        assert_eq!(batch[0].payload.as_ref(), b"hello");
        assert_eq!(batch[1].payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        official_ack(&client, &batch[1]).await;
        observe("/jsz?consumers=1");
        let refill = official_pull_batch(&consumer, 2).await;
        assert_eq!(refill[0].payload.as_ref(), b"hello");
        assert_eq!(refill[1].payload.as_ref(), b"third!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &refill[1]).await;
        observe("/jsz?consumers=1");
        official_ack(&client, &refill[0]).await;
        observe("/jsz?consumers=1");
    } else if max_ack_pending_two_redelivery {
        observe("/jsz?consumers=1");
        let batch = official_pull_batch(&consumer, 2).await;
        assert_eq!(batch[0].payload.as_ref(), b"hello");
        assert_eq!(batch[1].payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let redelivery = official_pull(&consumer).await;
        assert_eq!(redelivery.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        official_ack(&client, &batch[1]).await;
        observe("/jsz?consumers=1");
        official_ack(&client, &redelivery).await;
        observe("/jsz?consumers=1");
    } else if max_ack_pending_two {
        observe("/jsz?consumers=1");
        let batch = official_pull_batch(&consumer, 2).await;
        assert_eq!(batch[0].payload.as_ref(), b"hello");
        assert_eq!(batch[1].payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        let mut probe = consumer
            .fetch()
            .max_messages(1)
            .expires(Duration::from_millis(400))
            .messages()
            .await
            .expect("official max_ack_pending=2 probe stream");
        let probe_result = tokio::time::timeout(Duration::from_millis(700), probe.next()).await;
        assert!(
            !matches!(probe_result, Ok(Some(Ok(_)))),
            "max_ack_pending=2 must not deliver third while hello and world remain unacked"
        );
        drop(probe);
        observe("/jsz?consumers=1");
        official_ack(&client, &batch[0]).await;
        observe("/jsz?consumers=1");
        let third = official_pull(&consumer).await;
        assert_eq!(third.payload.as_ref(), b"third!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &third).await;
        observe("/jsz?consumers=1");
        official_ack(&client, &batch[1]).await;
        observe("/jsz?consumers=1");
    } else if max_deliver_zero_max_ack_one_repeated {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let redelivery_one = official_pull(&consumer).await;
        assert_eq!(redelivery_one.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let redelivery_two = official_pull(&consumer).await;
        assert_eq!(redelivery_two.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        official_ack(&client, &redelivery_two).await;
        observe("/jsz?consumers=1");
    } else if max_ack_pending_redelivery || max_deliver_zero_max_ack_one {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let redelivery = official_pull(&consumer).await;
        assert_eq!(redelivery.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        official_ack(&client, &redelivery).await;
        observe("/jsz?consumers=1");
    } else if max_ack_pending_zero {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        let next = official_pull(&consumer).await;
        assert_eq!(next.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &next).await;
        observe("/jsz?consumers=1");
    } else if max_ack_pending_reached {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        let mut probe = consumer
            .fetch()
            .max_messages(1)
            .expires(Duration::from_millis(400))
            .messages()
            .await
            .expect("official max_ack_pending probe stream");
        let probe_result = tokio::time::timeout(Duration::from_millis(700), probe.next()).await;
        assert!(
            !matches!(probe_result, Ok(Some(Ok(_)))),
            "max_ack_pending=1 must not deliver world while hello remains unacked"
        );
        drop(probe);
        observe("/jsz?consumers=1");
        official_ack(&client, &first).await;
        observe("/jsz?consumers=1");
        let next = official_pull(&consumer).await;
        assert_eq!(next.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &next).await;
        observe("/jsz?consumers=1");
    } else if double_term_ack {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        first
            .double_ack_with(async_nats::jetstream::AckKind::Term)
            .await
            .expect("official double TERM ACK");
        observe("/jsz?consumers=1");
        let next = official_pull(&consumer).await;
        assert_eq!(next.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &next).await;
        observe("/jsz?consumers=1");
    } else if double_progress_ack {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(3000)).await;
        first
            .double_ack_with(async_nats::jetstream::AckKind::Progress)
            .await
            .expect("official double progress ACK");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(6000)).await;
        let next = official_pull(&consumer).await;
        assert_eq!(next.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &next).await;
        observe("/jsz?consumers=1");
    } else if double_delayed_nak {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        first
            .double_ack_with(async_nats::jetstream::AckKind::Nak(Some(
                Duration::from_millis(300),
            )))
            .await
            .expect("official double delayed NAK");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(100)).await;
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(250)).await;
        observe("/jsz?consumers=1");
        let redelivery = official_pull(&consumer).await;
        assert_eq!(redelivery.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        official_ack(&client, &redelivery).await;
        observe("/jsz?consumers=1");
    } else if double_ack {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        first.double_ack().await.expect("official double ACK");
        observe("/jsz?consumers=1");
        let next = official_pull(&consumer).await;
        assert_eq!(next.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &next).await;
        observe("/jsz?consumers=1");
    } else if term_ack {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        first
            .ack_with(async_nats::jetstream::AckKind::Term)
            .await
            .expect("official TERM ACK");
        client.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        observe("/jsz?consumers=1");
        let next = official_pull(&consumer).await;
        assert_eq!(next.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &next).await;
        observe("/jsz?consumers=1");
    } else if progress_ack {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(3000)).await;
        first
            .ack_with(async_nats::jetstream::AckKind::Progress)
            .await
            .expect("official progress ACK");
        client.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(600)).await;
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(5400)).await;
        let next = official_pull(&consumer).await;
        assert_eq!(next.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &next).await;
        observe("/jsz?consumers=1");
    } else if exhausted_ack {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let redelivery = official_pull(&consumer).await;
        assert_eq!(redelivery.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let next = official_pull(&consumer).await;
        assert_eq!(next.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &redelivery).await;
        observe("/jsz?consumers=1");
        official_ack(&client, &next).await;
        observe("/jsz?consumers=1");
    } else if max_deliver_zero {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let redelivery = official_pull(&consumer).await;
        assert_eq!(redelivery.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        official_ack(&client, &redelivery).await;
        observe("/jsz?consumers=1");
    } else if max_deliver_one {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let next = official_pull(&consumer).await;
        assert_eq!(next.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &next).await;
        observe("/jsz?consumers=1");
    } else if max_deliver_reached || max_deliver_two_max_ack_one {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let redelivery = official_pull(&consumer).await;
        assert_eq!(redelivery.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let next = official_pull(&consumer).await;
        assert_eq!(next.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &next).await;
        observe("/jsz?consumers=1");
    } else if delayed_nak {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        first
            .ack_with(async_nats::jetstream::AckKind::Nak(Some(
                Duration::from_millis(300),
            )))
            .await
            .expect("official delayed NAK");
        client.flush().await.unwrap();
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(100)).await;
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(250)).await;
        observe("/jsz?consumers=1");
        let redelivery = official_pull(&consumer).await;
        assert_eq!(redelivery.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        official_ack(&client, &redelivery).await;
        observe("/jsz?consumers=1");
    } else if repeated_timeout {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let second = official_pull(&consumer).await;
        assert_eq!(second.payload.as_ref(), b"hello");
        assert!(
            second
                .reply
                .as_ref()
                .unwrap()
                .to_string()
                .starts_with("$JS.ACK.ORDERS.C1.")
        );
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let third = official_pull(&consumer).await;
        assert_eq!(third.payload.as_ref(), b"hello");
        assert!(
            third
                .reply
                .as_ref()
                .unwrap()
                .to_string()
                .starts_with("$JS.ACK.ORDERS.C1.")
        );
        observe("/jsz?consumers=1");
        official_ack(&client, &third).await;
        observe("/jsz?consumers=1");
        observe("/jsz?streams=1&consumers=1&config=1");
    } else if multi_pending {
        observe("/jsz?consumers=1");
        let first_batch = official_pull_batch(&consumer, 2).await;
        assert_eq!(first_batch[0].payload.as_ref(), b"hello");
        assert_eq!(first_batch[1].payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let redelivery = official_pull_batch(&consumer, 2).await;
        assert_eq!(redelivery[0].payload.as_ref(), b"hello");
        assert_eq!(redelivery[1].payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        for message in &redelivery {
            official_ack(&client, message).await;
        }
        observe("/jsz?consumers=1");
        observe("/jsz?streams=1&consumers=1&config=1");
    } else if ack_wait_timeout {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        assert!(
            first
                .reply
                .as_ref()
                .unwrap()
                .to_string()
                .starts_with("$JS.ACK.ORDERS.C1.")
        );
        observe("/jsz?consumers=1");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let redelivery = official_pull(&consumer).await;
        assert_eq!(redelivery.payload.as_ref(), b"hello");
        assert!(
            redelivery
                .reply
                .as_ref()
                .unwrap()
                .to_string()
                .starts_with("$JS.ACK.ORDERS.C1.")
        );
        observe("/jsz?consumers=1");
        official_ack(&client, &redelivery).await;
        observe("/jsz?consumers=1");
        let second = official_pull(&consumer).await;
        assert_eq!(second.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &second).await;
        observe("/jsz?consumers=1");
        observe("/jsz?streams=1&consumers=1&config=1");
    } else if nak_redelivery {
        observe("/jsz?consumers=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        assert!(
            first
                .reply
                .as_ref()
                .unwrap()
                .to_string()
                .starts_with("$JS.ACK.ORDERS.C1.")
        );
        observe("/jsz?consumers=1");
        official_nak(&client, &first).await;
        observe("/jsz?consumers=1");
        let redelivery = official_pull(&consumer).await;
        assert_eq!(redelivery.payload.as_ref(), b"hello");
        assert!(
            redelivery
                .reply
                .as_ref()
                .unwrap()
                .to_string()
                .starts_with("$JS.ACK.ORDERS.C1.2.1.2.")
        );
        observe("/jsz?consumers=1");
        observe("/jsz?consumers=1&config=1");
        official_ack(&client, &redelivery).await;
        observe("/jsz?consumers=1");
        let second = official_pull(&consumer).await;
        assert_eq!(second.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &second).await;
        observe("/jsz?consumers=1");
        observe("/jsz?streams=1&consumers=1&config=1");
    } else {
        observe("/jsz?consumers=1");
        observe("/jsz?consumers=1&config=1");
        observe("/jsz?streams=1&consumers=1");
        observe("/jsz?acc=$G&consumers=1");
        observe("/jsz?consumers=1&offset=0&limit=1");
        let first = official_pull(&consumer).await;
        assert_eq!(first.payload.as_ref(), b"hello");
        observe("/jsz?consumers=1");
        official_ack(&client, &first).await;
        observe("/jsz?consumers=1");
        observe("/jsz?consumers=1&config=1");
        let second = official_pull(&consumer).await;
        assert_eq!(second.payload.as_ref(), b"world!!");
        observe("/jsz?consumers=1");
        official_ack(&client, &second).await;
        observe("/jsz?consumers=1");
        observe("/jsz?streams=1&consumers=1&config=1");
    }
    drop(client);
    tokio::time::sleep(Duration::from_millis(120)).await;
    observe("/jsz?consumers=1");
    events
}

/// S42 dynamic `/jsz` workload using only the official async-nats typed
/// JetStream client for stream creation, publishes, consumer creation and
/// stream/consumer inspection.
async fn run_official_s42_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "-n",
            "official42",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.>".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs S42 create stream");
    observe("/jsz");
    observe("/jsz?accounts=1");
    observe("/jsz?streams=1");
    observe("/jsz?streams=1&config=1");
    observe("/jsz?raft=1");
    observe("/jsz?streams=1&raft=1");
    observe("/jsz?config=1");

    official_publish(&jetstream, "orders.new", b"hello").await;
    observe("/jsz");
    observe("/jsz?streams=1");
    official_publish(&jetstream, "orders.new", b"world!!").await;
    observe("/jsz");
    observe("/jsz?streams=1&config=1");

    let _consumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            ..Default::default()
        })
        .await
        .expect("official nats.rs S42 create consumer");
    observe("/jsz");
    observe("/jsz?raft=1");
    observe("/jsz?streams=1");
    observe("/jsz?consumers=1");
    drop(client);
    tokio::time::sleep(Duration::from_millis(120)).await;
    observe("/jsz");
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s42_dynamic_jsz_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s42");
    let ports = four_ports();
    let reference_events = run_official_s42_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events = run_official_s42_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 16);
    assert_eq!(candidate_events.len(), 16);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        assert_eq!(
            candidate_event, reference_event,
            "official nats.rs S42 normalized event {index} differs from nats-server v2.15.4"
        );
    }
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":1,"errors":0,"level":5})
    );
    assert_eq!(reference_events[0]["streams"], 1);
    assert_eq!(
        reference_events[3]["account_details"][0]["stream_detail"][0]["config"]["max_msgs"],
        -1
    );
    assert_eq!(reference_events[10]["messages"], 2);
    assert_eq!(reference_events[10]["bytes"], 64);
    assert_eq!(
        reference_events[11]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    assert_eq!(reference_events[11]["consumers"], 1);
    assert_eq!(
        reference_events[14]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]["name"],
        "C1"
    );
    eprintln!("S42 official nats.rs client reference differential: PASS (16 normalized events)");
}

fn json_differences(left: &Value, right: &Value, path: &str, output: &mut Vec<String>) {
    if left == right {
        return;
    }
    match (left, right) {
        (Value::Object(left), Value::Object(right)) => {
            for key in left
                .keys()
                .chain(right.keys().filter(|key| !left.contains_key(*key)))
            {
                let child = format!("{path}.{key}");
                match (left.get(key), right.get(key)) {
                    (Some(a), Some(b)) => json_differences(a, b, &child, output),
                    (a, b) => output.push(format!("{child}: reference={a:?} candidate={b:?}")),
                }
            }
        }
        (Value::Array(left), Value::Array(right)) if left.len() == right.len() => {
            for (index, (a, b)) in left.iter().zip(right).enumerate() {
                json_differences(a, b, &format!("{path}[{index}]"), output);
            }
        }
        _ => output.push(format!("{path}: reference={left} candidate={right}")),
    }
}

/// S40 `/accountz?acc=$G` JetStream-on dynamic workload using the official
/// async-nats core subscribe/queue_subscribe/publish/unsubscribe APIs.
async fn run_official_s40_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> (Vec<Value>, Vec<Value>) {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "-n",
            "official40",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let first = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats S40 first connect");
    let mut events = Vec::new();
    let mut subsz_events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let mut observe_subsz = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        subsz_events.push(value);
    };
    let _foo = first.subscribe("foo").await.expect("official SUB foo");
    let _work = first
        .queue_subscribe("work", "q1".to_owned())
        .await
        .expect("official queue SUB work q1");
    first.flush().await.unwrap();
    wait_accountz_field(monitor_port, "/account_detail/subscriptions", 7).await;
    observe("/accountz?acc=$G");
    observe_subsz("/subsz?acc=$G");
    observe_subsz("/subsz?subs=1&acc=$G");

    official_publish_core(&first, "foo", b"x").await;
    wait_accountz_field(monitor_port, "/account_detail/sublist_stats/num_matches", 1).await;
    observe("/accountz?acc=$G");
    observe_subsz("/subsz?acc=$G");
    observe_subsz("/subsz?subs=1&acc=$G");
    official_publish_core(&first, "foo", b"y").await;
    wait_http_field(
        monitor_port,
        "/subsz?subs=1&acc=$G",
        "/subscriptions_list/5/msgs",
        2,
    )
    .await;
    observe("/accountz?acc=$G");
    observe_subsz("/subsz?acc=$G");
    observe_subsz("/subsz?subs=1&acc=$G");

    let second = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats S40 second connect");
    official_publish_core(&second, "foo", b"z").await;
    wait_accountz_field(monitor_port, "/account_detail/sublist_stats/num_matches", 2).await;
    observe("/accountz?acc=$G");
    observe_subsz("/subsz?acc=$G");
    observe_subsz("/subsz?subs=1&acc=$G");
    let mut bar = second.subscribe("bar").await.expect("official SUB bar");
    second.flush().await.unwrap();
    wait_accountz_field(monitor_port, "/account_detail/subscriptions", 8).await;
    observe("/accountz?acc=$G");
    observe_subsz("/subsz?acc=$G");
    observe_subsz("/subsz?subs=1&acc=$G");

    official_publish_core(&first, "foo", b"w").await;
    wait_accountz_field(monitor_port, "/account_detail/sublist_stats/num_matches", 3).await;
    observe("/accountz?acc=$G");
    observe_subsz("/subsz?acc=$G");
    observe_subsz("/subsz?subs=1&acc=$G");
    bar.unsubscribe().await.expect("official UNSUB bar");
    second.flush().await.unwrap();
    wait_accountz_field(monitor_port, "/account_detail/subscriptions", 7).await;
    observe("/accountz?acc=$G");
    observe_subsz("/subsz?acc=$G");
    observe_subsz("/subsz?subs=1&acc=$G");

    drop(_foo);
    drop(_work);
    drop(first);
    tokio::time::sleep(Duration::from_millis(150)).await;
    wait_accountz_field(monitor_port, "/account_detail/client_connections", 1).await;
    observe("/accountz?acc=$G");
    observe_subsz("/subsz?acc=$G");
    observe_subsz("/subsz?subs=1&acc=$G");
    drop(bar);
    drop(second);
    tokio::time::sleep(Duration::from_millis(150)).await;
    wait_accountz_field(monitor_port, "/account_detail/client_connections", 0).await;
    observe("/accountz?acc=$G");
    observe_subsz("/subsz?acc=$G");
    observe_subsz("/subsz?subs=1&acc=$G");
    (events, subsz_events)
}

async fn official_publish_core(client: &async_nats::Client, subject: &str, payload: &[u8]) {
    client
        .publish(subject.to_owned(), payload.to_vec().into())
        .await
        .expect("official core publish");
    client.flush().await.unwrap();
}

async fn wait_accountz_field(monitor_port: u16, pointer: &str, expected: u64) {
    wait_http_field(monitor_port, "/accountz?acc=$G", pointer, expected).await;
}

async fn wait_http_field(monitor_port: u16, url: &str, pointer: &str, expected: u64) {
    let mut last = None;
    for _ in 0..200 {
        let value = http_json(monitor_port, url);
        let actual = value.pointer(pointer).and_then(Value::as_u64);
        if actual == Some(expected) {
            return;
        }
        last = actual;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{url} {pointer} did not reach {expected}; last={last:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s40_accountz_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s40");
    let ports = four_ports();
    let (reference_events, reference_subsz) =
        run_official_s40_suite(&reference, ports[0], ports[1], &store_dir).await;
    let (candidate_events, candidate_subsz) =
        run_official_s40_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 9);
    assert_eq!(candidate_events.len(), 9);
    assert_eq!(reference_subsz.len(), 18);
    assert_eq!(candidate_subsz.len(), 18);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S40 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value { &reference_events[index]["account_detail"] };
    assert_eq!(detail(0)["client_connections"], 1);
    assert_eq!(detail(0)["subscriptions"], 7);
    assert_eq!(detail(0)["sublist_stats"]["num_subscriptions"], 7);
    assert_eq!(detail(0)["sublist_stats"]["num_inserts"], 7);
    assert_eq!(detail(1)["sublist_stats"]["num_matches"], 1);
    assert_eq!(detail(1)["sublist_stats"]["num_cache"], 1);
    assert_eq!(detail(2)["sublist_stats"]["num_matches"], 1);
    assert_eq!(detail(3)["client_connections"], 2);
    assert_eq!(detail(3)["sublist_stats"]["num_matches"], 2);
    assert_eq!(detail(3)["sublist_stats"]["cache_hit_rate"], 0.5);
    assert_eq!(detail(4)["sublist_stats"]["num_subscriptions"], 8);
    assert_eq!(detail(4)["sublist_stats"]["num_inserts"], 8);
    assert_eq!(detail(5)["sublist_stats"]["num_matches"], 3);
    assert_eq!(detail(6)["sublist_stats"]["num_removes"], 1);
    assert_eq!(detail(6)["subscriptions"], 7);
    assert_eq!(detail(7)["client_connections"], 1);
    assert_eq!(detail(7)["sublist_stats"]["num_subscriptions"], 5);
    assert_eq!(detail(7)["sublist_stats"]["num_cache"], 0);
    assert_eq!(detail(7)["sublist_stats"]["num_removes"], 3);
    assert_eq!(detail(8)["client_connections"], 0);
    assert_eq!(detail(8)["sublist_stats"]["num_matches"], 3);
    eprintln!("S40 official nats.rs client reference differential: PASS (9 normalized events)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s41_subsz_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s41");
    let ports = four_ports();
    let (_, mut reference_subsz) =
        run_official_s40_suite(&reference, ports[0], ports[1], &store_dir).await;
    let (_, mut candidate_subsz) =
        run_official_s40_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    normalize_external_client_cids(&mut reference_subsz);
    normalize_external_client_cids(&mut candidate_subsz);
    assert_eq!(reference_subsz.len(), 18);
    assert_eq!(candidate_subsz.len(), 18);
    for (index, (reference_event, candidate_event)) in reference_subsz
        .iter()
        .zip(candidate_subsz.iter())
        .enumerate()
    {
        assert_eq!(
            candidate_event, reference_event,
            "official nats.rs S41 normalized event {index} differs from nats-server v2.15.4"
        );
    }
    let stats = |index: usize| -> &Value { &reference_subsz[index * 2] };
    let details = |index: usize| -> &Value { &reference_subsz[index * 2 + 1] };
    let list = |index: usize| -> &Vec<Value> {
        details(index)["subscriptions_list"]
            .as_array()
            .expect("subscriptions_list")
    };
    assert_eq!(stats(0)["num_subscriptions"], 7);
    assert_eq!(stats(0)["num_inserts"], 7);
    assert_eq!(stats(0)["num_matches"], 0);
    assert_eq!(details(0)["total"], 7);
    assert_eq!(list(0).len(), 7);
    assert_eq!(list(0)[4]["subject"], "$JS.API.>");
    assert_eq!(list(0)[5]["subject"], "foo");
    assert_eq!(list(0)[6]["subject"], "work");
    assert_eq!(list(0)[6]["qgroup"], "q1");
    let first_client_cid = list(0)[5]["cid"].as_u64().expect("first client cid");
    assert_eq!(list(0)[6]["cid"], first_client_cid);
    assert!(
        first_client_cid > 5,
        "external cid follows internal account clients"
    );
    assert_eq!(stats(1)["num_matches"], 1);
    assert_eq!(stats(1)["num_cache"], 1);
    assert_eq!(list(1)[5]["msgs"], 1);
    assert_eq!(stats(2)["num_matches"], 1);
    assert_eq!(list(2)[5]["msgs"], 2);
    assert_eq!(stats(3)["num_matches"], 2);
    assert_eq!(stats(3)["num_cache"], 1);
    assert_eq!(stats(3)["cache_hit_rate"], 0.5);
    assert_eq!(details(3)["total"], 7);
    assert_eq!(stats(4)["num_subscriptions"], 8);
    assert_eq!(stats(4)["num_inserts"], 8);
    assert_eq!(details(4)["total"], 8);
    assert_eq!(list(4).len(), 8);
    assert_eq!(list(4)[7]["subject"], "bar");
    let second_client_cid = list(4)[7]["cid"].as_u64().expect("second client cid");
    assert!(second_client_cid > first_client_cid);
    assert_eq!(stats(5)["num_matches"], 3);
    assert_eq!(list(5)[5]["msgs"], 4);
    assert_eq!(stats(6)["num_subscriptions"], 7);
    assert_eq!(stats(6)["num_inserts"], 8);
    assert_eq!(stats(6)["num_removes"], 1);
    assert_eq!(stats(6)["num_matches"], 3);
    assert_eq!(stats(6)["num_cache"], 1);
    assert_eq!(details(6)["total"], 7);
    assert_eq!(list(6).len(), 7);
    assert_eq!(list(6)[6]["subject"], "work");
    assert_eq!(stats(7)["num_subscriptions"], 5);
    assert_eq!(stats(7)["num_cache"], 0);
    assert_eq!(stats(7)["num_removes"], 3);
    assert_eq!(stats(7)["num_matches"], 3);
    assert_eq!(stats(7)["max_fanout"], 0);
    assert_eq!(stats(7)["avg_fanout"], 0);
    assert_eq!(details(7)["total"], 5);
    assert_eq!(list(7).len(), 5);
    assert_eq!(stats(8)["num_subscriptions"], 5);
    assert_eq!(stats(8)["num_matches"], 3);
    assert_eq!(details(8)["total"], 5);
    eprintln!("S41 official nats.rs client reference differential: PASS (18 subsz events)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s43_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s43");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 12);
    assert_eq!(candidate_events.len(), 12);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        assert_eq!(
            candidate_event, reference_event,
            "official nats.rs S43 normalized event {index} differs from nats-server v2.15.4"
        );
    }
    eprintln!("S43 official nats.rs client reference differential: PASS (12 normalized events)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s44_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s44");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, true, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, true, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 10);
    assert_eq!(candidate_events.len(), 10);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        assert_eq!(
            candidate_event, reference_event,
            "official nats.rs S44 normalized event {index} differs from nats-server v2.15.4"
        );
    }
    let detail =
        &reference_events[3]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["num_redelivered"], 1);
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    eprintln!("S44 official nats.rs client reference differential: PASS (10 normalized events)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s45_ack_wait_timeout_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s45");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, true, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, true, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 8);
    assert_eq!(candidate_events.len(), 8);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S45 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(4)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(4)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(5)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(5)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(5)["num_pending"], 0);
    assert_eq!(detail(5)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S45 ack_wait timeout official nats.rs client reference differential: PASS (8 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s46_multi_pending_ack_wait_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s46");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, true, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, true, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 6);
    assert_eq!(candidate_events.len(), 6);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S46 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["num_ack_pending"], 2);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 4);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(2)["num_redelivered"], 2);
    assert_eq!(detail(2)["num_ack_pending"], 2);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 4);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S46 multi-pending ack_wait official nats.rs client reference differential: PASS (6 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s47_repeated_ack_wait_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s47");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, true, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, true, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 7);
    assert_eq!(candidate_events.len(), 7);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S47 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    // Upstream num_redelivered counts redelivered messages (unique pending
    // entries), not the total number of redelivery attempts for one message.
    assert_eq!(detail(3)["num_redelivered"], 1);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 1);
    // After ACKing the redelivered hello, no redelivery remains pending.
    assert_eq!(detail(4)["num_redelivered"], 0);
    assert_eq!(detail(4)["num_ack_pending"], 0);
    assert_eq!(detail(4)["num_pending"], 1);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S47 repeated ack_wait timeouts official nats.rs client reference differential: PASS (7 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s48_delayed_nak_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s48");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, true, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, true, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 8);
    assert_eq!(candidate_events.len(), 8);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S48 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    for index in 2..=4 {
        assert_eq!(detail(index)["delivered"]["consumer_seq"], 1);
        assert_eq!(detail(index)["delivered"]["stream_seq"], 1);
        assert_eq!(detail(index)["num_redelivered"], 0);
        assert_eq!(detail(index)["num_ack_pending"], 1);
        assert_eq!(detail(index)["num_pending"], 1);
    }
    assert_eq!(detail(5)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(5)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(5)["num_redelivered"], 1);
    assert_eq!(detail(5)["num_ack_pending"], 1);
    assert_eq!(detail(6)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(6)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(6)["num_redelivered"], 0);
    assert_eq!(detail(6)["num_ack_pending"], 0);
    assert_eq!(detail(6)["num_pending"], 1);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S48 delayed NAK official nats.rs client reference differential: PASS (8 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s49_max_deliver_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s49");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, true, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, true, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 6);
    assert_eq!(candidate_events.len(), 6);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S49 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 2);
    // The exhausted hello still counts as a redelivered message even though
    // it is no longer eligible for delivery/ACK-pending accounting.
    assert_eq!(detail(3)["num_redelivered"], 1);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(4)["num_redelivered"], 1);
    assert_eq!(detail(4)["num_ack_pending"], 0);
    assert_eq!(detail(4)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S49 max_deliver official nats.rs client reference differential: PASS (6 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s50_max_deliver_one_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s50");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false, true,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false, true,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 5);
    assert_eq!(candidate_events.len(), 5);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S50 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S50 max_deliver one official nats.rs client reference differential: PASS (5 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s51_max_deliver_zero_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s51");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, true, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, true, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 5);
    assert_eq!(candidate_events.len(), 5);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S51 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    // The /jsz?consumers=1 events omit consumer config; unlimited behavior is
    // proven by the redelivery below after an explicit typed max_deliver=0.
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 1);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S51 max_deliver zero normalization official nats.rs client reference differential: PASS (5 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s52_exhausted_ack_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s52");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, true, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, true, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 7);
    assert_eq!(candidate_events.len(), 7);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S52 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["num_redelivered"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(3)["num_redelivered"], 1);
    // ACK of an exhausted message removes its pending record and records
    // ack activity, but does not advance ack_floor.
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(4)["num_redelivered"], 0);
    assert_eq!(detail(4)["num_ack_pending"], 1);
    assert_eq!(detail(5)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(5)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(5)["num_ack_pending"], 0);
    assert_eq!(detail(5)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S52 exhausted ACK official nats.rs client reference differential: PASS (7 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s53_progress_ack_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s53");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, true, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, true, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 6);
    assert_eq!(candidate_events.len(), 6);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S53 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 2);
    assert_eq!(detail(3)["num_pending"], 0);
    // ACKing world while earlier hello remains pending cannot advance the
    // contiguous ack floor past the gap.
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(4)["num_redelivered"], 0);
    assert_eq!(detail(4)["num_ack_pending"], 1);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S53 progress ACK official nats.rs client reference differential: PASS (6 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s54_term_ack_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s54");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, true, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, true, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 6);
    assert_eq!(candidate_events.len(), 6);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S54 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(4)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S54 TERM ACK official nats.rs client reference differential: PASS (6 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s55_double_ack_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s55");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, true, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, true, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 6);
    assert_eq!(candidate_events.len(), 6);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S55 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(4)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S55 double ACK official nats.rs client reference differential: PASS (6 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s56_double_delayed_nak_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s56");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, true, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, true, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 8);
    assert_eq!(candidate_events.len(), 8);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S56 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    for index in 2..=4 {
        assert_eq!(detail(index)["delivered"]["consumer_seq"], 1);
        assert_eq!(detail(index)["delivered"]["stream_seq"], 1);
        assert_eq!(detail(index)["num_redelivered"], 0);
        assert_eq!(detail(index)["num_ack_pending"], 1);
        assert_eq!(detail(index)["num_pending"], 1);
    }
    assert_eq!(detail(5)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(5)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(5)["num_redelivered"], 1);
    assert_eq!(detail(5)["num_ack_pending"], 1);
    assert_eq!(detail(6)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(6)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(6)["num_redelivered"], 0);
    assert_eq!(detail(6)["num_ack_pending"], 0);
    assert_eq!(detail(6)["num_pending"], 1);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S56 double delayed NAK official nats.rs client reference differential: PASS (8 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s57_double_progress_ack_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s57");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, true, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, true, false, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 6);
    assert_eq!(candidate_events.len(), 6);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S57 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 2);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(4)["num_redelivered"], 0);
    assert_eq!(detail(4)["num_ack_pending"], 1);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S57 double progress ACK official nats.rs client reference differential: PASS (6 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s58_double_term_ack_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s58");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, true, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, true, false, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 6);
    assert_eq!(candidate_events.len(), 6);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S58 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(4)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S58 double TERM ACK official nats.rs client reference differential: PASS (6 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s59_max_ack_pending_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s59");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, true, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, true, false, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 7);
    assert_eq!(candidate_events.len(), 7);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S59 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 1);
    assert_eq!(detail(4)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(4)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(4)["num_ack_pending"], 1);
    assert_eq!(detail(4)["num_pending"], 0);
    assert_eq!(detail(5)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(5)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(5)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S59 max_ack_pending official nats.rs client reference differential: PASS (7 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s60_max_ack_pending_zero_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s60");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, true, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, true, false, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 5);
    assert_eq!(candidate_events.len(), 5);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S60 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(2)["num_ack_pending"], 2);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S60 max_ack_pending zero official nats.rs client reference differential: PASS (5 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s61_max_ack_pending_redelivery_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s61");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, true, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, true, false,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 5);
    assert_eq!(candidate_events.len(), 5);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S61 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 1);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S61 max_ack_pending redelivery official nats.rs client reference differential: PASS (5 normalized events)"
    );
}

fn wait_push_acks(monitor_port: u16) {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let value = http_json(monitor_port, "/jsz?consumers=1");
        let detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
        if detail["num_ack_pending"] == 0 {
            return;
        }
        if Instant::now() >= deadline {
            panic!("typed push ACKs were not applied before deadline: {detail}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_push_bound(monitor_port: u16) {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let value = http_json(monitor_port, "/jsz?consumers=1");
        let detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
        if detail["push_bound"] == true {
            return;
        }
        if Instant::now() >= deadline {
            panic!(
                "typed push consumer did not bind its deliver_group workers before deadline: {detail}"
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_push_unbound(monitor_port: u16) {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let value = http_json(monitor_port, "/jsz?consumers=1");
        let detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
        if detail.get("push_bound").and_then(Value::as_bool) != Some(true) {
            return;
        }
        if Instant::now() >= deadline {
            panic!(
                "typed push consumer stayed bound after its last delivery subscription was removed: {detail}"
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_official_push_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
    nak: bool,
    limit: bool,
    limit_two: bool,
    full_refill: bool,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpush",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push stream");
    official_publish(&jetstream, "orders.new", b"hello").await;
    official_publish(&jetstream, "orders.new", b"world!!").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.deliver".to_owned(),
            filter_subject: "orders.new".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            max_ack_pending: if limit {
                1
            } else if limit_two || full_refill {
                2
            } else {
                0
            },
            ..Default::default()
        })
        .await
        .expect("official nats.rs create typed push consumer");
    observe("/jsz?consumers=1");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe push deliver subject");
    if full_refill {
        let hello = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("typed push refill hello timed out")
            .expect("typed push messages ended")
            .expect("typed push hello error");
        assert_eq!(hello.payload.as_ref(), b"hello");
        let world = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("typed push refill world timed out")
            .expect("typed push messages ended")
            .expect("typed push world error");
        assert_eq!(world.payload.as_ref(), b"world!!");
        official_publish(&jetstream, "orders.new", b"third!!").await;
        let blocked = tokio::time::timeout(Duration::from_millis(300), messages.next()).await;
        assert!(
            blocked.is_err(),
            "typed push max_ack_pending=2 full slots must block third!!"
        );
        hello.ack().await.expect("typed push refill hello ACK");
        let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("typed push refill third timed out")
            .expect("typed push messages ended")
            .expect("typed push third error");
        assert_eq!(third.payload.as_ref(), b"third!!");
        observe("/jsz?consumers=1");
        third.ack().await.expect("typed push refill third ACK");
        world.ack().await.expect("typed push refill world ACK");
        client.flush().await.expect("flush typed push refill ACKs");
        wait_push_acks(monitor_port);
        observe("/jsz?consumers=1");
        return events;
    } else if limit_two {
        for expected in [b"hello".as_slice(), b"world!!".as_slice()] {
            let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
                .await
                .expect("official typed push two-slot delivery timed out")
                .expect("official typed push messages ended")
                .expect("official typed push two-slot delivery error");
            assert_eq!(message.payload.as_ref(), expected);
            message
                .ack()
                .await
                .expect("official typed push two-slot ACK");
        }
    } else if limit {
        let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("official typed push limited first delivery timed out")
            .expect("official typed push messages ended")
            .expect("official typed push limited first delivery error");
        assert_eq!(first.payload.as_ref(), b"hello");
        let early = tokio::time::timeout(Duration::from_millis(300), messages.next()).await;
        assert!(
            early.is_err(),
            "typed push max_ack_pending=1 must hold world!! until hello is ACKed"
        );
        first
            .ack()
            .await
            .expect("official typed push limited hello ACK");
        client.flush().await.expect("flush limited hello ACK");
        let world = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("official typed push world delivery after ACK timed out")
            .expect("official typed push messages ended")
            .expect("official typed push world delivery error");
        assert_eq!(world.payload.as_ref(), b"world!!");
        world
            .ack()
            .await
            .expect("official typed push limited world ACK");
    } else if nak {
        let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("official typed push first delivery timed out")
            .expect("official typed push messages ended")
            .expect("official typed push first delivery error");
        assert_eq!(first.payload.as_ref(), b"hello");
        first
            .ack_with(async_nats::jetstream::AckKind::Nak(None))
            .await
            .expect("official typed push NAK");
        let mut redelivered = false;
        for _ in 0..2 {
            let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
                .await
                .expect("official typed push post-NAK delivery timed out")
                .expect("official typed push messages ended")
                .expect("official typed push post-NAK delivery error");
            if message.payload.as_ref() == b"hello" {
                redelivered = true;
            } else {
                assert_eq!(message.payload.as_ref(), b"world!!");
            }
            message
                .ack()
                .await
                .expect("official typed push post-NAK ACK");
        }
        assert!(redelivered, "typed push NAK must redeliver hello");
    } else {
        for expected in [b"hello".as_slice(), b"world!!".as_slice()] {
            let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
                .await
                .expect("official typed push existing delivery timed out")
                .expect("official typed push messages ended")
                .expect("official typed push delivery error");
            assert_eq!(message.payload.as_ref(), expected);
            message
                .ack()
                .await
                .expect("official typed push existing ACK");
        }
    }
    client
        .flush()
        .await
        .expect("flush typed push existing ACKs");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"third!!").await;
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("official typed push new delivery timed out")
        .expect("official typed push messages ended")
        .expect("official typed push new delivery error");
    assert_eq!(third.payload.as_ref(), b"third!!");
    observe("/jsz?consumers=1");
    third.ack().await.expect("official typed push new ACK");
    client.flush().await.expect("flush typed push third ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_ack_wait_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushackwait",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create ack_wait push stream");
    official_publish(&jetstream, "orders.new", b"hello").await;
    official_publish(&jetstream, "orders.new", b"world!!").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.deliver".to_owned(),
            filter_subject: "orders.new".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_millis(500),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create typed push ack_wait consumer");
    observe("/jsz?consumers=1");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe push ack_wait deliver subject");

    // First pass: the two existing messages, both unacknowledged.
    for (expected_payload, expected_consumer_seq) in [(&b"hello"[..], 1), (&b"world!!"[..], 2)] {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("typed push ack_wait first delivery timed out")
            .expect("typed push ack_wait messages ended")
            .expect("typed push ack_wait first delivery error");
        assert_eq!(message.payload.as_ref(), expected_payload);
        let info = message
            .info()
            .expect("typed push ack_wait first delivery info");
        assert_eq!(info.delivered, 1);
        assert_eq!(info.consumer_sequence, expected_consumer_seq);
        assert_eq!(info.stream_sequence, expected_consumer_seq);
    }

    // No pull, publish, NAK or ACK is sent here. Only the server's ack_wait
    // timer can make both unacknowledged messages due for redelivery.
    let mut redelivered = Vec::new();
    for (expected_payload, expected_stream_seq, expected_consumer_seq) in
        [(&b"hello"[..], 1, 3), (&b"world!!"[..], 2, 4)]
    {
        let message = tokio::time::timeout(Duration::from_secs(3), messages.next())
            .await
            .expect("typed push ack_wait timer redelivery timed out")
            .expect("typed push ack_wait messages ended")
            .expect("typed push ack_wait timer redelivery error");
        assert_eq!(message.payload.as_ref(), expected_payload);
        let info = message.info().expect("typed push ack_wait redelivery info");
        assert_eq!(info.delivered, 2);
        assert_eq!(info.stream_sequence, expected_stream_seq);
        assert_eq!(info.consumer_sequence, expected_consumer_seq);
        redelivered.push(message);
    }
    observe("/jsz?consumers=1");
    for message in redelivered {
        message
            .ack()
            .await
            .expect("typed push ack_wait redelivery ACK");
    }
    client.flush().await.expect("flush push ack_wait ACKs");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");

    official_publish(&jetstream, "orders.new", b"third!!").await;
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("typed push ack_wait third delivery timed out")
        .expect("typed push ack_wait messages ended")
        .expect("typed push ack_wait third delivery error");
    assert_eq!(third.payload.as_ref(), b"third!!");
    let info = third.info().expect("typed push ack_wait third info");
    assert_eq!(info.delivered, 1);
    assert_eq!(info.stream_sequence, 3);
    assert_eq!(info.consumer_sequence, 5);
    third.ack().await.expect("typed push ack_wait third ACK");
    client.flush().await.expect("flush push ack_wait third ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_max_deliver_one_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushmaxdeliverone",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push exhaustion stream");
    official_publish(&jetstream, "orders.new", b"hello").await;
    official_publish(&jetstream, "orders.new", b"world!!").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.deliver".to_owned(),
            filter_subject: "orders.new".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_millis(500),
            max_deliver: 1,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create typed push max_deliver=1 consumer");
    observe("/jsz?consumers=1");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe push max_deliver=1 deliver subject");
    for (expected_payload, expected_seq) in [(&b"hello"[..], 1), (&b"world!!"[..], 2)] {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("typed push max_deliver=1 initial delivery timed out")
            .expect("typed push max_deliver=1 messages ended")
            .expect("typed push max_deliver=1 initial delivery error");
        assert_eq!(message.payload.as_ref(), expected_payload);
        let info = message.info().expect("typed push max_deliver=1 info");
        assert_eq!(info.delivered, 1);
        assert_eq!(info.stream_sequence, expected_seq);
        assert_eq!(info.consumer_sequence, expected_seq);
    }

    // Both first deliveries remain unacknowledged. max_deliver=1 means the
    // ack_wait expiry exhausts them instead of redelivering them.
    wait_push_acks(monitor_port);
    let unexpected = tokio::time::timeout(Duration::from_millis(200), messages.next()).await;
    assert!(
        unexpected.is_err(),
        "typed push max_deliver=1 must not redeliver an exhausted message"
    );
    observe("/jsz?consumers=1");

    official_publish(&jetstream, "orders.new", b"third!!").await;
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("typed push max_deliver=1 third delivery timed out")
        .expect("typed push max_deliver=1 messages ended")
        .expect("typed push max_deliver=1 third delivery error");
    assert_eq!(third.payload.as_ref(), b"third!!");
    let info = third.info().expect("typed push max_deliver=1 third info");
    assert_eq!(info.delivered, 1);
    assert_eq!(info.stream_sequence, 3);
    assert_eq!(info.consumer_sequence, 3);
    observe("/jsz?consumers=1");
    third
        .ack()
        .await
        .expect("typed push max_deliver=1 third ACK");
    client
        .flush()
        .await
        .expect("flush push max_deliver=1 third ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_delayed_nak_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushdelayednak",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push delayed NAK stream");
    official_publish(&jetstream, "orders.new", b"hello").await;
    official_publish(&jetstream, "orders.new", b"world!!").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.deliver".to_owned(),
            filter_subject: "orders.new".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(5),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create typed push delayed NAK consumer");
    observe("/jsz?consumers=1");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe push delayed NAK deliver subject");
    let hello = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("typed push delayed NAK initial hello timed out")
        .expect("typed push delayed NAK messages ended")
        .expect("typed push delayed NAK initial hello error");
    assert_eq!(hello.payload.as_ref(), b"hello");
    let hello_info = hello.info().expect("typed push delayed NAK hello info");
    assert_eq!(hello_info.delivered, 1);
    assert_eq!(hello_info.stream_sequence, 1);
    assert_eq!(hello_info.consumer_sequence, 1);
    let world = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("typed push delayed NAK initial world timed out")
        .expect("typed push delayed NAK messages ended")
        .expect("typed push delayed NAK initial world error");
    assert_eq!(world.payload.as_ref(), b"world!!");
    let world_info = world.info().expect("typed push delayed NAK world info");
    assert_eq!(world_info.delivered, 1);
    assert_eq!(world_info.stream_sequence, 2);
    assert_eq!(world_info.consumer_sequence, 2);

    // Delay the hello NAK by 300ms. ack_wait is 5s, so only the explicit
    // delayed-NAK deadline can make hello due without any further input.
    hello
        .ack_with(async_nats::jetstream::AckKind::Nak(Some(
            Duration::from_millis(300),
        )))
        .await
        .expect("typed push delayed NAK hello");
    client.flush().await.expect("flush typed push delayed NAK");
    let redelivered = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("typed push delayed NAK timer redelivery timed out")
        .expect("typed push delayed NAK messages ended")
        .expect("typed push delayed NAK timer redelivery error");
    assert_eq!(redelivered.payload.as_ref(), b"hello");
    let redelivered_info = redelivered
        .info()
        .expect("typed push delayed NAK redelivery info");
    assert_eq!(redelivered_info.delivered, 2);
    assert_eq!(redelivered_info.stream_sequence, 1);
    assert_eq!(redelivered_info.consumer_sequence, 3);
    observe("/jsz?consumers=1");

    redelivered
        .ack()
        .await
        .expect("typed push delayed NAK redelivery ACK");
    world.ack().await.expect("typed push delayed NAK world ACK");
    client
        .flush()
        .await
        .expect("flush typed push delayed NAK ACKs");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");

    official_publish(&jetstream, "orders.new", b"third!!").await;
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("typed push delayed NAK third delivery timed out")
        .expect("typed push delayed NAK messages ended")
        .expect("typed push delayed NAK third delivery error");
    assert_eq!(third.payload.as_ref(), b"third!!");
    let info = third.info().expect("typed push delayed NAK third info");
    assert_eq!(info.delivered, 1);
    assert_eq!(info.stream_sequence, 3);
    assert_eq!(info.consumer_sequence, 4);
    third.ack().await.expect("typed push delayed NAK third ACK");
    client
        .flush()
        .await
        .expect("flush typed push delayed NAK third ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_deliver_by_start_sequence_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialbystartseq",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create by_start_sequence stream");
    for payload in [b"hello".as_slice(), b"world!!", b"third!!", b"fourth!"] {
        official_publish(&jetstream, "orders.new", payload).await;
    }
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::ByStartSequence {
                start_sequence: 3,
            },
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create by_start_sequence pull consumer");
    observe("/jsz?consumers=1");

    let third = official_pull(&consumer).await;
    assert_eq!(third.payload.as_ref(), b"third!!");
    observe("/jsz?consumers=1");
    official_ack(&client, &third).await;
    observe("/jsz?consumers=1");
    let fourth = official_pull(&consumer).await;
    assert_eq!(fourth.payload.as_ref(), b"fourth!");
    official_ack(&client, &fourth).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_deliver_by_start_time_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialbystarttime",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create by_start_time stream");
    official_publish(&jetstream, "orders.new", b"hello").await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let start_time = time::OffsetDateTime::now_utc();
    tokio::time::sleep(Duration::from_millis(100)).await;
    official_publish(&jetstream, "orders.new", b"world!!").await;
    official_publish(&jetstream, "orders.new", b"third!!").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.deliver".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::ByStartTime {
                start_time,
            },
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create by_start_time push consumer");
    observe("/jsz?consumers=1");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe push by_start_time deliver subject");
    let mut delivered = Vec::new();
    for (expected_payload, expected_stream_seq, expected_consumer_seq) in
        [(&b"world!!"[..], 2, 1), (&b"third!!"[..], 3, 2)]
    {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("typed push by_start_time delivery timed out")
            .expect("typed push by_start_time messages ended")
            .expect("typed push by_start_time delivery error");
        assert_eq!(message.payload.as_ref(), expected_payload);
        let info = message.info().expect("typed push by_start_time info");
        assert_eq!(info.delivered, 1);
        assert_eq!(info.stream_sequence, expected_stream_seq);
        assert_eq!(info.consumer_sequence, expected_consumer_seq);
        delivered.push(message);
    }
    observe("/jsz?consumers=1");
    for message in delivered {
        message.ack().await.expect("typed push by_start_time ACK");
    }
    client.flush().await.expect("flush push by_start_time ACKs");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"fourth!").await;
    let fourth = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("typed push by_start_time fourth timed out")
        .expect("typed push by_start_time messages ended")
        .expect("typed push by_start_time fourth error");
    assert_eq!(fourth.payload.as_ref(), b"fourth!");
    let info = fourth.info().expect("typed push by_start_time fourth info");
    assert_eq!(info.delivered, 1);
    assert_eq!(info.stream_sequence, 4);
    assert_eq!(info.consumer_sequence, 3);
    fourth
        .ack()
        .await
        .expect("typed push by_start_time fourth ACK");
    client
        .flush()
        .await
        .expect("flush push by_start_time fourth ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_deliver_group_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushgroup",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push deliver_group stream");
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.deliver".to_owned(),
            deliver_group: Some("workers".to_owned()),
            filter_subject: "orders.new".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create typed push deliver_group consumer");
    observe("/jsz?consumers=1");
    let mut worker_a = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe first deliver_group worker");
    let mut worker_b = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe second deliver_group worker");
    client
        .flush()
        .await
        .expect("flush both deliver_group queue subscriptions");
    wait_push_bound(monitor_port);
    observe("/jsz?consumers=1");

    const JOBS: usize = 32;
    for index in 0..JOBS {
        let payload = format!("job-{index:02}");
        official_publish(&jetstream, "orders.new", payload.as_bytes()).await;
    }
    let deadline = Instant::now() + Duration::from_secs(8);
    let mut payloads = Vec::with_capacity(JOBS);
    let mut delivered = Vec::with_capacity(JOBS);
    let mut worker_a_count = 0usize;
    let mut worker_b_count = 0usize;
    while payloads.len() < JOBS {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let (worker, result) = tokio::time::timeout(remaining, async {
            tokio::select! {
                message = worker_a.next() => (0usize, message),
                message = worker_b.next() => (1usize, message),
            }
        })
        .await
        .expect("typed push deliver_group job collection timed out");
        let message = result
            .expect("typed push deliver_group worker stream ended")
            .expect("typed push deliver_group worker delivery error");
        if worker == 0 {
            worker_a_count += 1;
        } else {
            worker_b_count += 1;
        }
        payloads.push(
            String::from_utf8(message.payload.to_vec())
                .expect("deliver_group payload must be UTF-8"),
        );
        delivered.push(message);
    }
    payloads.sort();
    let mut expected: Vec<String> = (0..JOBS).map(|index| format!("job-{index:02}")).collect();
    expected.sort();
    assert_eq!(
        payloads, expected,
        "deliver_group must deliver every published job exactly once"
    );
    assert!(
        worker_a_count > 0 && worker_b_count > 0,
        "deliver_group should distribute 32 jobs across both active queue workers: a={worker_a_count} b={worker_b_count}"
    );
    for message in delivered {
        message
            .ack()
            .await
            .expect("typed push deliver_group job ACK");
    }
    client
        .flush()
        .await
        .expect("flush typed push deliver_group ACKs");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_rebind_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushrebind",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push rebind stream");
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.deliver".to_owned(),
            filter_subject: "orders.new".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create typed push rebind consumer");
    observe("/jsz?consumers=1");

    let first_subscription = consumer
        .messages()
        .await
        .expect("official nats.rs first push subscription");
    client.flush().await.expect("flush first push subscription");
    wait_push_bound(monitor_port);
    observe("/jsz?consumers=1");

    drop(first_subscription);
    client.flush().await.expect("flush push unsubscribe");
    wait_push_unbound(monitor_port);
    observe("/jsz?consumers=1");

    let mut second_subscription = consumer
        .messages()
        .await
        .expect("official nats.rs second push subscription");
    client
        .flush()
        .await
        .expect("flush second push subscription");
    wait_push_bound(monitor_port);
    official_publish(&jetstream, "orders.new", b"hello").await;
    let hello = tokio::time::timeout(Duration::from_secs(2), second_subscription.next())
        .await
        .expect("typed push rebound delivery timed out")
        .expect("typed push rebound messages ended")
        .expect("typed push rebound delivery error");
    assert_eq!(hello.payload.as_ref(), b"hello");
    let info = hello.info().expect("typed push rebound hello info");
    assert_eq!(info.delivered, 1);
    assert_eq!(info.stream_sequence, 1);
    assert_eq!(info.consumer_sequence, 1);
    observe("/jsz?consumers=1");
    hello.ack().await.expect("typed push rebound hello ACK");
    client.flush().await.expect("flush typed push rebound ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_headers_only_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushheaders",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push headers_only stream");
    let mut first_headers = async_nats::HeaderMap::new();
    first_headers.insert("X-Test", "yes");
    jetstream
        .publish_with_headers("orders.new", first_headers, b"hello".to_vec().into())
        .await
        .expect("official nats.rs headers_only first publish request")
        .await
        .expect("official nats.rs headers_only first publish ack");
    official_publish(&jetstream, "orders.new", b"world!!").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.deliver".to_owned(),
            filter_subject: "orders.new".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            headers_only: true,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create typed push headers_only consumer");
    observe("/jsz?consumers=1");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe push headers_only deliver subject");
    let mut delivered = Vec::new();
    for (expected_size, expected_user_header, expected_stream_seq, expected_consumer_seq) in
        [("5", true, 1usize, 1usize), ("7", false, 2, 2)]
    {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("typed push headers_only delivery timed out")
            .expect("typed push headers_only messages ended")
            .expect("typed push headers_only delivery error");
        assert!(
            message.payload.is_empty(),
            "headers_only must not deliver the message payload"
        );
        let headers = message
            .headers
            .as_ref()
            .expect("headers_only delivery must include NATS headers");
        assert_eq!(
            headers.get("Nats-Msg-Size").map(|value| value.as_str()),
            Some(expected_size)
        );
        assert_eq!(
            headers.get("X-Test").map(|value| value.as_str()),
            expected_user_header.then_some("yes")
        );
        let info = message.info().expect("typed push headers_only info");
        assert_eq!(info.delivered, 1);
        assert_eq!(info.stream_sequence, expected_stream_seq as u64);
        assert_eq!(info.consumer_sequence, expected_consumer_seq as u64);
        delivered.push(message);
    }
    observe("/jsz?consumers=1");
    for message in delivered {
        message.ack().await.expect("typed push headers_only ACK");
    }
    client
        .flush()
        .await
        .expect("flush typed push headers_only ACKs");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_last_per_subject_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officiallps",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create last_per_subject stream");
    for (subject, payload) in [
        ("orders.a", b"a1".as_slice()),
        ("orders.b", b"b1"),
        ("orders.a", b"a2"),
        ("orders.b", b"b2"),
        ("orders.a", b"a3"),
    ] {
        official_publish(&jetstream, subject, payload).await;
    }
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::LastPerSubject,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create last_per_subject pull consumer");
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.a", b"a4").await;
    official_publish(&jetstream, "orders.c", b"c1").await;
    observe("/jsz?consumers=1");
    for (index, (expected_subject, expected_payload, expected_stream_seq)) in [
        ("orders.b", &b"b2"[..], 4u64),
        ("orders.a", &b"a3"[..], 5),
        ("orders.a", &b"a4"[..], 6),
        ("orders.c", &b"c1"[..], 7),
    ]
    .into_iter()
    .enumerate()
    {
        let message = official_pull_any(&consumer).await;
        assert_eq!(message.subject.as_str(), expected_subject);
        assert_eq!(message.payload.as_ref(), expected_payload);
        let info = message
            .info()
            .expect("official pull last_per_subject message info");
        assert_eq!(info.stream_sequence, expected_stream_seq);
        assert_eq!(info.consumer_sequence, index as u64 + 1);
        official_ack(&client, &message).await;
    }
    client
        .flush()
        .await
        .expect("flush pull last_per_subject ACKs");
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_last_per_subject_deleted_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officiallpsdeleted",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create deleted last_per_subject stream");
    for (subject, payload) in [
        ("orders.a", b"a1".as_slice()),
        ("orders.b", b"b1"),
        ("orders.a", b"a2"),
        ("orders.b", b"b2"),
        ("orders.a", b"a3"),
    ] {
        official_publish(&jetstream, subject, payload).await;
    }
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::LastPerSubject,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create deleted last_per_subject pull consumer");
    observe("/jsz?consumers=1");
    assert!(
        stream
            .delete_message(5)
            .await
            .expect("official nats.rs delete last_per_subject snapshot message")
    );
    official_publish(&jetstream, "orders.a", b"a4").await;
    official_publish(&jetstream, "orders.c", b"c1").await;
    observe("/jsz?consumers=1");
    for (index, (expected_subject, expected_payload, expected_stream_seq)) in [
        ("orders.b", &b"b2"[..], 4u64),
        ("orders.a", &b"a4"[..], 6),
        ("orders.c", &b"c1"[..], 7),
    ]
    .into_iter()
    .enumerate()
    {
        let message = official_pull_any(&consumer).await;
        assert_eq!(message.subject.as_str(), expected_subject);
        assert_eq!(message.payload.as_ref(), expected_payload);
        let info = message
            .info()
            .expect("official deleted last_per_subject message info");
        assert_eq!(info.stream_sequence, expected_stream_seq);
        assert_eq!(info.consumer_sequence, index as u64 + 1);
        official_ack(&client, &message).await;
    }
    official_publish(&jetstream, "orders.a", b"a5").await;
    let fifth = official_pull_any(&consumer).await;
    assert_eq!(fifth.subject.as_str(), "orders.a");
    assert_eq!(fifth.payload.as_ref(), b"a5");
    let info = fifth
        .info()
        .expect("official deleted last_per_subject fifth message info");
    assert_eq!(info.stream_sequence, 8);
    assert_eq!(info.consumer_sequence, 4);
    official_ack(&client, &fifth).await;
    client
        .flush()
        .await
        .expect("flush deleted last_per_subject ACKs");
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_last_per_subject_ttl_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officiallpsttl",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_age: Duration::from_millis(500),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create ttl last_per_subject stream");
    for (subject, payload) in [
        ("orders.a", b"a1".as_slice()),
        ("orders.b", b"b1"),
        ("orders.a", b"a2"),
        ("orders.b", b"b2"),
        ("orders.a", b"a3"),
    ] {
        official_publish(&jetstream, subject, payload).await;
    }
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::LastPerSubject,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create ttl last_per_subject pull consumer");
    observe("/jsz?consumers=1");
    tokio::time::sleep(Duration::from_millis(850)).await;
    let _refreshed = jetstream
        .get_stream("ORDERS")
        .await
        .expect("official nats.rs refresh ttl stream info");
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.a", b"a4").await;
    official_publish(&jetstream, "orders.c", b"c1").await;
    for (expected_subject, expected_payload, expected_stream_seq) in
        [("orders.a", &b"a4"[..], 6u64), ("orders.c", &b"c1"[..], 7)]
    {
        let message = official_pull_any(&consumer).await;
        assert_eq!(message.subject.as_str(), expected_subject);
        assert_eq!(message.payload.as_ref(), expected_payload);
        let info = message.info().expect("ttl last_per_subject message info");
        assert_eq!(info.stream_sequence, expected_stream_seq);
        assert_eq!(info.consumer_sequence, expected_stream_seq - 5);
        official_ack(&client, &message).await;
    }
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.a", b"a5").await;
    let last = official_pull_any(&consumer).await;
    assert_eq!(last.subject.as_str(), "orders.a");
    assert_eq!(last.payload.as_ref(), b"a5");
    let info = last.info().expect("ttl last_per_subject final info");
    assert_eq!(info.stream_sequence, 8);
    assert_eq!(info.consumer_sequence, 3);
    official_ack(&client, &last).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_last_per_subject_max_ack_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officiallpsmaxack",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create lps max_ack stream");
    for (subject, payload) in [
        ("orders.a", b"a1".as_slice()),
        ("orders.b", b"b1"),
        ("orders.a", b"a2"),
        ("orders.b", b"b2"),
        ("orders.a", b"a3"),
    ] {
        official_publish(&jetstream, subject, payload).await;
    }
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::LastPerSubject,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_ack_pending: 1,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create lps max_ack_pending=1 consumer");
    observe("/jsz?consumers=1");
    for (expected_payload, expected_stream_seq, expected_consumer_seq) in
        [(&b"b2"[..], 4u64, 1u64), (&b"a3"[..], 5, 2)]
    {
        let message = official_pull_any(&consumer).await;
        assert_eq!(message.payload.as_ref(), expected_payload);
        let info = message.info().expect("lps max_ack message info");
        assert_eq!(info.stream_sequence, expected_stream_seq);
        assert_eq!(info.consumer_sequence, expected_consumer_seq);
        observe("/jsz?consumers=1");
        official_ack(&client, &message).await;
        observe("/jsz?consumers=1");
    }
    official_publish(&jetstream, "orders.a", b"a4").await;
    official_publish(&jetstream, "orders.a", b"a5").await;
    for (expected_payload, expected_stream_seq, expected_consumer_seq) in
        [(&b"a4"[..], 6u64, 3u64), (&b"a5"[..], 7, 4)]
    {
        let message = official_pull_any(&consumer).await;
        assert_eq!(message.payload.as_ref(), expected_payload);
        let info = message.info().expect("lps max_ack post-snapshot info");
        assert_eq!(info.stream_sequence, expected_stream_seq);
        assert_eq!(info.consumer_sequence, expected_consumer_seq);
        official_ack(&client, &message).await;
    }
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_waiting_request_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullwaiting",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create pull waiting stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create pull waiting consumer");
    observe("/jsz?consumers=1");
    let mut waiting = consumer
        .fetch()
        .max_messages(1)
        .expires(Duration::from_secs(2))
        .messages()
        .await
        .expect("official nats.rs waiting fetch stream");
    client.flush().await.expect("flush waiting fetch request");
    tokio::time::sleep(Duration::from_millis(120)).await;
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = tokio::time::timeout(Duration::from_secs(1), waiting.next())
        .await
        .expect("official nats.rs waiting fetch did not receive newly published message")
        .expect("official nats.rs waiting fetch stream ended without message")
        .expect("official nats.rs waiting fetch delivery error");
    assert_eq!(message.payload.as_ref(), b"hello");
    let info = message.info().expect("official waiting fetch message info");
    assert_eq!(info.delivered, 1);
    assert_eq!(info.stream_sequence, 1);
    assert_eq!(info.consumer_sequence, 1);
    observe("/jsz?consumers=1");
    official_ack(&client, &message).await;
    observe("/jsz?consumers=1");

    let mut empty_wait = consumer
        .fetch()
        .max_messages(1)
        .expires(Duration::from_millis(250))
        .messages()
        .await
        .expect("official nats.rs expiring waiting fetch stream");
    client
        .flush()
        .await
        .expect("flush expiring waiting fetch request");
    let result = tokio::time::timeout(Duration::from_secs(1), empty_wait.next())
        .await
        .expect("official nats.rs waiting fetch did not finish at server expiry");
    assert!(
        !matches!(result, Some(Ok(_))),
        "expired waiting fetch must not deliver a message"
    );
    events
}

async fn run_official_pull_waiting_batch_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullwaitbatch",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create waiting batch stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create waiting batch consumer");
    observe("/jsz?consumers=1");
    let mut waiting = consumer
        .batch()
        .max_messages(3)
        .expires(Duration::from_secs(2))
        .messages()
        .await
        .expect("official nats.rs waiting batch fetch stream");
    client
        .flush()
        .await
        .expect("flush waiting batch fetch request");
    tokio::time::sleep(Duration::from_millis(120)).await;
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"one").await;
    official_publish(&jetstream, "orders.new", b"two").await;
    let mut messages = Vec::new();
    for (expected_payload, expected_seq) in [(&b"one"[..], 1u64), (&b"two"[..], 2)] {
        let message = tokio::time::timeout(Duration::from_secs(1), waiting.next())
            .await
            .expect("waiting batch fetch did not receive published message")
            .expect("waiting batch fetch ended before partial batch")
            .expect("waiting batch fetch delivery error");
        assert_eq!(message.payload.as_ref(), expected_payload);
        let info = message.info().expect("waiting batch message info");
        assert_eq!(info.stream_sequence, expected_seq);
        assert_eq!(info.consumer_sequence, expected_seq);
        messages.push(message);
    }
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"three").await;
    let third = tokio::time::timeout(Duration::from_secs(1), waiting.next())
        .await
        .expect("waiting batch fetch did not receive final message")
        .expect("waiting batch fetch ended before final message")
        .expect("waiting batch final delivery error");
    assert_eq!(third.payload.as_ref(), b"three");
    let info = third.info().expect("waiting batch third message info");
    assert_eq!(info.stream_sequence, 3);
    assert_eq!(info.consumer_sequence, 3);
    messages.push(third);
    observe("/jsz?consumers=1");
    for message in messages {
        official_ack(&client, &message).await;
    }
    observe("/jsz?consumers=1");
    let mut partial_fetch = consumer
        .fetch()
        .max_messages(3)
        .expires(Duration::from_secs(2))
        .messages()
        .await
        .expect("official nats.rs partial no_wait fetch stream");
    client
        .flush()
        .await
        .expect("flush partial no_wait fetch request");
    tokio::time::sleep(Duration::from_millis(120)).await;
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"four").await;
    let fourth = tokio::time::timeout(Duration::from_secs(1), partial_fetch.next())
        .await
        .expect("partial no_wait fetch did not receive available message")
        .expect("partial no_wait fetch ended before available message")
        .expect("partial no_wait fetch delivery error");
    assert_eq!(fourth.payload.as_ref(), b"four");
    let info = fourth.info().expect("partial no_wait fourth info");
    assert_eq!(info.stream_sequence, 4);
    assert_eq!(info.consumer_sequence, 4);
    let ended = tokio::time::timeout(Duration::from_secs(1), partial_fetch.next())
        .await
        .expect("partial no_wait fetch did not end after draining available messages");
    assert!(
        !matches!(ended, Some(Ok(_))),
        "partial no_wait fetch must end instead of waiting for the missing remainder"
    );
    observe("/jsz?consumers=1");
    official_ack(&client, &fourth).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_max_waiting_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullmaxwaiting",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create max_waiting stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_waiting: 1,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create max_waiting=1 pull consumer");
    observe("/jsz?consumers=1");
    let mut first_wait = consumer
        .fetch()
        .max_messages(1)
        .expires(Duration::from_secs(2))
        .messages()
        .await
        .expect("official nats.rs first max_waiting fetch");
    client
        .flush()
        .await
        .expect("flush first max_waiting fetch request");
    tokio::time::sleep(Duration::from_millis(120)).await;
    observe("/jsz?consumers=1");
    let mut second_wait = consumer
        .fetch()
        .max_messages(1)
        .expires(Duration::from_secs(2))
        .messages()
        .await
        .expect("official nats.rs second max_waiting fetch");
    client
        .flush()
        .await
        .expect("flush second max_waiting fetch request");
    let rejected = tokio::time::timeout(Duration::from_millis(500), second_wait.next())
        .await
        .expect("second waiting request beyond max_waiting was not rejected immediately");
    assert!(
        !matches!(rejected, Some(Ok(_))),
        "max_waiting=1 must reject the second concurrent waiting request"
    );
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = tokio::time::timeout(Duration::from_secs(1), first_wait.next())
        .await
        .expect("first waiting request did not receive hello after second was rejected")
        .expect("first waiting request stream ended unexpectedly")
        .expect("first waiting request delivery error");
    assert_eq!(message.payload.as_ref(), b"hello");
    official_ack(&client, &message).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_waiting_disconnect_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullwaitdisconnect",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create waiting disconnect stream");
    let _consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create waiting disconnect consumer");
    observe("/jsz?consumers=1");
    {
        let waiting_client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
            .await
            .expect("official nats.rs connect separate waiting client");
        let waiting_js = async_nats::jetstream::new(waiting_client.clone());
        let waiting_stream = waiting_js
            .get_stream("ORDERS")
            .await
            .expect("official nats.rs get stream on waiting client");
        let waiting_consumer: async_nats::jetstream::consumer::PullConsumer = waiting_stream
            .get_consumer("C1")
            .await
            .expect("official nats.rs get pull consumer on waiting client");
        let waiting_fetch = waiting_consumer
            .fetch()
            .max_messages(1)
            .expires(Duration::from_secs(30))
            .messages()
            .await
            .expect("official nats.rs long waiting fetch");
        waiting_client
            .flush()
            .await
            .expect("flush long waiting fetch request");
        tokio::time::sleep(Duration::from_millis(120)).await;
        observe("/jsz?consumers=1");
        drop(waiting_fetch);
        drop(waiting_consumer);
        drop(waiting_stream);
        drop(waiting_js);
        drop(waiting_client);
    }
    let mut pruned = false;
    for _ in 0..100 {
        let raw = http_json(monitor_port, "/jsz?consumers=1");
        if raw["account_details"][0]["stream_detail"][0]["consumer_detail"][0]["num_waiting"] == 0 {
            pruned = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        pruned,
        "disconnecting the waiting client must prune its waiting request"
    );
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_heartbeat_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullheartbeat",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create heartbeat stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create heartbeat consumer");
    observe("/jsz?consumers=1");
    let mut waiting = consumer
        .batch()
        .max_messages(1)
        .expires(Duration::from_secs(2))
        .heartbeat(Duration::from_millis(200))
        .messages()
        .await
        .expect("official nats.rs heartbeat waiting batch");
    client
        .flush()
        .await
        .expect("flush heartbeat waiting batch request");
    match tokio::time::timeout(Duration::from_millis(450), waiting.next()).await {
        Err(_) => {}
        Ok(Some(Err(error))) => {
            panic!("official nats.rs heartbeat waiting batch reported missing heartbeat: {error}")
        }
        Ok(Some(Ok(message))) => {
            panic!("unexpected delivery before publish: {message:?}")
        }
        Ok(None) => panic!("heartbeat waiting batch ended before publish"),
    }
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = tokio::time::timeout(Duration::from_secs(1), waiting.next())
        .await
        .expect("heartbeat waiting batch did not receive hello after publish")
        .expect("heartbeat waiting batch ended after publish")
        .expect("heartbeat waiting batch delivery error");
    assert_eq!(message.payload.as_ref(), b"hello");
    official_ack(&client, &message).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_filter_subjects_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullfiltersubjects",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create filter_subjects stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subjects: vec!["orders.a".to_owned(), "orders.b".to_owned()],
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create filter_subjects pull consumer");
    observe("/jsz?consumers=1");
    for (subject, payload) in [
        ("orders.a", b"a1".as_slice()),
        ("orders.c", b"c1"),
        ("orders.b", b"b1"),
        ("orders.a", b"a2"),
    ] {
        official_publish(&jetstream, subject, payload).await;
    }
    observe("/jsz?consumers=1");
    for (expected_subject, expected_payload, expected_stream_seq) in [
        ("orders.a", &b"a1"[..], 1u64),
        ("orders.b", &b"b1"[..], 3),
        ("orders.a", &b"a2"[..], 4),
    ] {
        let message = official_pull_any(&consumer).await;
        assert_eq!(message.subject.as_str(), expected_subject);
        assert_eq!(message.payload.as_ref(), expected_payload);
        let info = message.info().expect("filter_subjects message info");
        assert_eq!(info.stream_sequence, expected_stream_seq);
        official_ack(&client, &message).await;
    }
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_filter_subjects_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushfiltersubjects",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push filter_subjects stream");
    for (subject, payload) in [
        ("orders.a", b"a1".as_slice()),
        ("orders.c", b"c1"),
        ("orders.b", b"b1"),
        ("orders.a", b"a2"),
    ] {
        official_publish(&jetstream, subject, payload).await;
    }
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.deliver".to_owned(),
            filter_subjects: vec!["orders.a".to_owned(), "orders.b".to_owned()],
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push filter_subjects consumer");
    observe("/jsz?consumers=1");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe push filter_subjects messages");
    for expected in [b"a1".as_slice(), b"b1", b"a2"] {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("push filter_subjects delivery timed out")
            .expect("push filter_subjects messages ended")
            .expect("push filter_subjects delivery error");
        assert_eq!(message.payload.as_ref(), expected);
        message.ack().await.expect("push filter_subjects ACK");
    }
    client
        .flush()
        .await
        .expect("flush push filter_subjects ACKs");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_consumer_update_ack_wait_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullupdateackwait",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update pull consumer");
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"hello").await;
    let first = official_pull_any(&consumer).await;
    assert_eq!(first.payload.as_ref(), b"hello");
    let info = first.info().expect("update first delivery info");
    assert_eq!(info.stream_sequence, 1);
    assert_eq!(info.consumer_sequence, 1);
    observe("/jsz?consumers=1");
    let updated: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_millis(300),
            ..Default::default()
        })
        .await
        .expect("official nats.rs update pull consumer ack_wait");
    observe("/jsz?consumers=1");
    tokio::time::sleep(Duration::from_millis(450)).await;
    let redelivered = official_pull_any(&updated).await;
    assert_eq!(redelivered.payload.as_ref(), b"hello");
    let info = redelivered.info().expect("update redelivery info");
    assert_eq!(info.stream_sequence, 1);
    assert_eq!(info.consumer_sequence, 2);
    assert_eq!(info.delivered, 2);
    official_ack(&client, &redelivered).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_consumer_update_max_ack_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullupdatemaxack",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update max_ack stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_ack_pending: 1,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update max_ack_pending=1 consumer");
    observe("/jsz?consumers=1");
    for payload in [b"one".as_slice(), b"two", b"three"] {
        official_publish(&jetstream, "orders.new", payload).await;
    }
    let first = official_pull_any(&consumer).await;
    assert_eq!(first.payload.as_ref(), b"one");
    assert_eq!(
        first
            .info()
            .expect("update max_ack first info")
            .stream_sequence,
        1
    );
    observe("/jsz?consumers=1");
    let mut blocked = consumer
        .fetch()
        .max_messages(1)
        .expires(Duration::from_millis(200))
        .messages()
        .await
        .expect("official nats.rs blocked fetch after max_ack_pending=1");
    let blocked_result = tokio::time::timeout(Duration::from_millis(500), blocked.next())
        .await
        .expect("blocked fetch did not finish at expires");
    assert!(
        !matches!(blocked_result, Some(Ok(_))),
        "max_ack_pending=1 must block a second unacknowledged delivery"
    );
    let updated: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_ack_pending: 2,
            ..Default::default()
        })
        .await
        .expect("official nats.rs update max_ack_pending to 2");
    let second = official_pull_any(&updated).await;
    assert_eq!(second.payload.as_ref(), b"two");
    let info = second.info().expect("update max_ack second info");
    assert_eq!(info.stream_sequence, 2);
    assert_eq!(info.consumer_sequence, 2);
    observe("/jsz?consumers=1");
    official_ack(&client, &first).await;
    official_ack(&client, &second).await;
    let third = official_pull_any(&updated).await;
    assert_eq!(third.payload.as_ref(), b"three");
    let info = third.info().expect("update max_ack third info");
    assert_eq!(info.stream_sequence, 3);
    assert_eq!(info.consumer_sequence, 3);
    official_ack(&client, &third).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_consumer_update_filter_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullupdatefilter",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update filter stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.a".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update filter consumer");
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.a", b"a1").await;
    official_publish(&jetstream, "orders.b", b"b1").await;
    let first = official_pull_any(&consumer).await;
    assert_eq!(first.subject.as_str(), "orders.a");
    assert_eq!(first.payload.as_ref(), b"a1");
    official_ack(&client, &first).await;
    observe("/jsz?consumers=1");
    let updated: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.b".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs update consumer filter to orders.b");
    observe("/jsz?consumers=1");
    let second = official_pull_any(&updated).await;
    assert_eq!(second.subject.as_str(), "orders.b");
    assert_eq!(second.payload.as_ref(), b"b1");
    let info = second.info().expect("update filter second info");
    assert_eq!(info.stream_sequence, 2);
    assert_eq!(info.consumer_sequence, 2);
    official_ack(&client, &second).await;
    official_publish(&jetstream, "orders.b", b"b2").await;
    let third = official_pull_any(&updated).await;
    assert_eq!(third.subject.as_str(), "orders.b");
    assert_eq!(third.payload.as_ref(), b"b2");
    let info = third.info().expect("update filter third info");
    assert_eq!(info.stream_sequence, 3);
    assert_eq!(info.consumer_sequence, 3);
    official_ack(&client, &third).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_consumer_update_max_deliver_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullupdatemaxdeliver",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update max_deliver stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_millis(200),
            max_deliver: 1,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update max_deliver=1 consumer");
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"hello").await;
    let first = official_pull_any(&consumer).await;
    assert_eq!(first.payload.as_ref(), b"hello");
    observe("/jsz?consumers=1");
    let updated: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_millis(200),
            max_deliver: 2,
            ..Default::default()
        })
        .await
        .expect("official nats.rs update max_deliver to 2");
    observe("/jsz?consumers=1");
    tokio::time::sleep(Duration::from_millis(250)).await;
    let redelivered = official_pull_any(&updated).await;
    assert_eq!(redelivered.payload.as_ref(), b"hello");
    let info = redelivered
        .info()
        .expect("update max_deliver redelivery info");
    assert_eq!(info.stream_sequence, 1);
    assert_eq!(info.consumer_sequence, 2);
    assert_eq!(info.delivered, 2);
    official_ack(&client, &redelivered).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_consumer_update_reject_immutable_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullupdatereject",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create reject update stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create reject update consumer");
    observe("/jsz?consumers=1");
    let rejected = stream
        .update_consumer::<async_nats::jetstream::consumer::pull::Config>(
            async_nats::jetstream::consumer::pull::Config {
                durable_name: Some("C1".to_owned()),
                deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                filter_subject: "orders.>".to_owned(),
                replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
                ack_wait: Duration::from_secs(30),
                ..Default::default()
            },
        )
        .await;
    assert!(
        rejected.is_err(),
        "updating deliver_policy must be rejected as immutable"
    );
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = official_pull_any(&consumer).await;
    assert_eq!(message.payload.as_ref(), b"hello");
    official_ack(&client, &message).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_consumer_update_headers_only_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullupdateheaders",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update headers_only stream");
    let _consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            headers_only: false,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update headers_only consumer");
    observe("/jsz?consumers=1");
    let updated: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            headers_only: true,
            ..Default::default()
        })
        .await
        .expect("official nats.rs update headers_only to true");
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = official_pull_any(&updated).await;
    assert_eq!(message.subject.as_str(), "orders.new");
    assert!(message.payload.is_empty());
    let headers = message
        .headers
        .as_ref()
        .expect("headers_only delivery must include headers");
    assert_eq!(
        headers.get("Nats-Msg-Size").map(|value| value.as_str()),
        Some("5")
    );
    official_ack(&client, &message).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_consumer_update_reject_max_waiting_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullupdaterejectmaxw",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create reject max_waiting stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create reject max_waiting consumer");
    observe("/jsz?consumers=1");
    let rejected = stream
        .update_consumer::<async_nats::jetstream::consumer::pull::Config>(
            async_nats::jetstream::consumer::pull::Config {
                durable_name: Some("C1".to_owned()),
                deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                filter_subject: "orders.>".to_owned(),
                replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
                ack_wait: Duration::from_secs(30),
                max_waiting: 100,
                ..Default::default()
            },
        )
        .await;
    assert!(
        rejected.is_err(),
        "updating max_waiting must be rejected as immutable"
    );
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = official_pull_any(&consumer).await;
    assert_eq!(message.payload.as_ref(), b"hello");
    official_ack(&client, &message).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_consumer_update_description_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullupdatedesc",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update description stream");
    let _consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            description: Some("before".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update description consumer");
    observe("/jsz?consumers=1");
    let mut updated: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            description: Some("after".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs update description to after");
    observe("/jsz?consumers=1");
    let updated_info = updated.info().await.expect("get updated description info");
    assert_eq!(updated_info.config.description.as_deref(), Some("after"));
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = official_pull_any(&updated).await;
    assert_eq!(message.payload.as_ref(), b"hello");
    official_ack(&client, &message).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_consumer_update_metadata_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullupdatemeta",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update metadata stream");
    let mut before = std::collections::HashMap::new();
    before.insert("env".to_owned(), "before".to_owned());
    let _consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            metadata: before,
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create update metadata consumer");
    observe("/jsz?consumers=1");
    let mut after = std::collections::HashMap::new();
    after.insert("env".to_owned(), "after".to_owned());
    let mut updated: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            metadata: after,
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs update metadata env to after");
    observe("/jsz?consumers=1");
    let updated_info = updated.info().await.expect("get updated metadata info");
    assert_eq!(
        updated_info.config.metadata.get("env").map(String::as_str),
        Some("after")
    );
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = official_pull_any(&updated).await;
    assert_eq!(message.payload.as_ref(), b"hello");
    official_ack(&client, &message).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_consumer_update_ack_wait_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushupdateackwait",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push update ack_wait stream");
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.deliver".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push update ack_wait consumer");
    observe("/jsz?consumers=1");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe push update ack_wait messages");
    official_publish(&jetstream, "orders.new", b"hello").await;
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("push update ack_wait first delivery timed out")
        .expect("push update ack_wait messages ended")
        .expect("push update ack_wait first delivery error");
    assert_eq!(first.payload.as_ref(), b"hello");
    observe("/jsz?consumers=1");
    let _updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.deliver".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_millis(300),
            ..Default::default()
        })
        .await
        .expect("official nats.rs update push ack_wait to 300ms");
    observe("/jsz?consumers=1");
    tokio::time::sleep(Duration::from_millis(450)).await;
    let redelivered = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("push update ack_wait redelivery timed out")
        .expect("push update ack_wait messages ended")
        .expect("push update ack_wait redelivery error");
    assert_eq!(redelivered.payload.as_ref(), b"hello");
    let info = redelivered
        .info()
        .expect("push update ack_wait redelivery info");
    assert_eq!(info.stream_sequence, 1);
    assert_eq!(info.consumer_sequence, 2);
    assert_eq!(info.delivered, 2);
    redelivered
        .ack()
        .await
        .expect("push update ack_wait redelivery ACK");
    client
        .flush()
        .await
        .expect("flush push update ack_wait ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_consumer_update_deliver_subject_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushupdatedeliver",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let mut updated_sub = client
        .subscribe("_INBOX.s106.updated")
        .await
        .expect("official nats.rs subscribe updated deliver subject");
    client
        .flush()
        .await
        .expect("flush updated deliver subject subscription");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push update deliver_subject stream");
    let _consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s106.old".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push update deliver_subject consumer");
    observe("/jsz?consumers=1");
    let _updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s106.updated".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs update deliver_subject to updated inbox");
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = tokio::time::timeout(Duration::from_secs(2), updated_sub.next())
        .await
        .expect("push update deliver_subject delivery timed out")
        .expect("push update deliver_subject subscriber ended");
    assert_eq!(message.payload.as_ref(), b"hello");
    let reply = message
        .reply
        .clone()
        .expect("push update deliver_subject ACK reply subject");
    client
        .publish(reply, "+ACK".into())
        .await
        .expect("publish push update deliver_subject ACK");
    client
        .flush()
        .await
        .expect("flush push update deliver_subject ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_consumer_update_deliver_subject_late_interest_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushupdatedeliverlate",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push update late interest stream");
    let _consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s107.old".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push update late interest consumer");
    observe("/jsz?consumers=1");
    let _updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s107.updated".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs update deliver_subject before interest exists");
    observe("/jsz?consumers=1");
    let mut updated_sub = client
        .subscribe("_INBOX.s107.updated")
        .await
        .expect("official nats.rs late subscribe updated deliver subject");
    client
        .flush()
        .await
        .expect("flush late updated deliver subject subscription");
    wait_push_bound(monitor_port);
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = tokio::time::timeout(Duration::from_secs(2), updated_sub.next())
        .await
        .expect("push update late interest delivery timed out")
        .expect("push update late interest subscriber ended");
    assert_eq!(message.payload.as_ref(), b"hello");
    let reply = message
        .reply
        .clone()
        .expect("push update late interest ACK reply subject");
    client
        .publish(reply, "+ACK".into())
        .await
        .expect("publish push update late interest ACK");
    client
        .flush()
        .await
        .expect("flush push update late interest ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_consumer_update_max_ack_pending_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushupdatemaxack",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push update max_ack_pending stream");
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s108.deliver".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_ack_pending: 1,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push update max_ack_pending=1 consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe push update max_ack_pending");
    wait_push_bound(monitor_port);
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"one").await;
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("push update max_ack_pending first delivery timed out")
        .expect("push update max_ack_pending messages ended")
        .expect("push update max_ack_pending first delivery error");
    assert_eq!(first.payload.as_ref(), b"one");
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"two").await;
    let blocked = tokio::time::timeout(Duration::from_millis(200), messages.next()).await;
    assert!(
        blocked.is_err(),
        "max_ack_pending=1 must hold second push delivery while first is unacked"
    );
    let _updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s108.deliver".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_ack_pending: 2,
            ..Default::default()
        })
        .await
        .expect("official nats.rs update push max_ack_pending to 2");
    observe("/jsz?consumers=1");
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("push update max_ack_pending second delivery timed out")
        .expect("push update max_ack_pending messages ended")
        .expect("push update max_ack_pending second delivery error");
    assert_eq!(second.payload.as_ref(), b"two");
    observe("/jsz?consumers=1");
    first.ack().await.expect("ACK first push delivery");
    second.ack().await.expect("ACK second push delivery");
    client.flush().await.expect("flush first/second push ACKs");
    wait_push_acks(monitor_port);
    official_publish(&jetstream, "orders.new", b"three").await;
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("push update max_ack_pending third delivery timed out")
        .expect("push update max_ack_pending messages ended")
        .expect("push update max_ack_pending third delivery error");
    assert_eq!(third.payload.as_ref(), b"three");
    third.ack().await.expect("ACK third push delivery");
    client.flush().await.expect("flush third push ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_consumer_update_filter_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushupdatefilter",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push update filter stream");
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s109.deliver".to_owned(),
            filter_subject: "orders.a".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push update filter consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe push update filter messages");
    wait_push_bound(monitor_port);
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.a", b"a1").await;
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("push update filter first delivery timed out")
        .expect("push update filter messages ended")
        .expect("push update filter first delivery error");
    assert_eq!(first.payload.as_ref(), b"a1");
    first
        .ack()
        .await
        .expect("ACK first push update filter delivery");
    client
        .flush()
        .await
        .expect("flush first push update filter ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.b", b"b1").await;
    let muted_old_filter = tokio::time::timeout(Duration::from_millis(150), messages.next()).await;
    assert!(
        muted_old_filter.is_err(),
        "nonmatching publish must not wake a push consumer still filtered to orders.a"
    );
    observe("/jsz?consumers=1");
    let _updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s109.deliver".to_owned(),
            filter_subject: "orders.b".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs update push filter orders.a→orders.b");
    observe("/jsz?consumers=1");
    let eager_after_filter_update =
        tokio::time::timeout(Duration::from_millis(150), messages.next()).await;
    assert!(
        eager_after_filter_update.is_err(),
        "filter update alone must not immediately push historical b1 before a new signal"
    );
    official_publish(&jetstream, "orders.b", b"b2").await;
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("push update filter historical b1 timed out after new signal")
        .expect("push update filter messages ended")
        .expect("push update filter historical b1 delivery error");
    assert_eq!(second.payload.as_ref(), b"b1");
    let info = second.info().expect("push update filter second info");
    assert_eq!(info.stream_sequence, 2);
    assert_eq!(info.consumer_sequence, 2);
    assert_eq!(info.delivered, 1);
    observe("/jsz?consumers=1");
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("push update filter new b2 timed out")
        .expect("push update filter messages ended")
        .expect("push update filter new b2 delivery error");
    assert_eq!(third.payload.as_ref(), b"b2");
    let info = third.info().expect("push update filter third info");
    assert_eq!(info.stream_sequence, 3);
    assert_eq!(info.consumer_sequence, 3);
    assert_eq!(info.delivered, 1);
    observe("/jsz?consumers=1");
    second
        .ack()
        .await
        .expect("ACK second push update filter delivery");
    third
        .ack()
        .await
        .expect("ACK third push update filter delivery");
    client
        .flush()
        .await
        .expect("flush second/third push update filter ACKs");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_consumer_update_deliver_subject_force_expire_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushupdatedeliverforce",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let mut new_sub = client
        .subscribe("_INBOX.s110.new")
        .await
        .expect("official nats.rs subscribe new deliver subject before pending expiry");
    client.flush().await.expect("flush new deliver subject");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create deliver_subject force expiry stream");
    let _consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s110.old".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create deliver_subject force expiry consumer");
    let mut old_sub = client
        .subscribe("_INBOX.s110.old")
        .await
        .expect("official nats.rs subscribe old deliver subject");
    client.flush().await.expect("flush old deliver subject");
    wait_push_bound(monitor_port);
    official_publish(&jetstream, "orders.new", b"hello").await;
    let first = tokio::time::timeout(Duration::from_secs(2), old_sub.next())
        .await
        .expect("deliver_subject force expiry first delivery timed out")
        .expect("deliver_subject force expiry old messages ended");
    assert_eq!(first.payload.as_ref(), b"hello");
    observe("/jsz?consumers=1");
    let rejected = stream
        .update_consumer::<async_nats::jetstream::consumer::push::Config>(
            async_nats::jetstream::consumer::push::Config {
                durable_name: Some("pusher".to_owned()),
                deliver_subject: "_INBOX.s110.new".to_owned(),
                filter_subject: "orders.>".to_owned(),
                deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
                ack_wait: Duration::from_secs(30),
                ..Default::default()
            },
        )
        .await;
    assert!(
        rejected.is_err(),
        "updating deliver_subject while the old destination still has interest must be rejected"
    );
    observe("/jsz?consumers=1");
    old_sub
        .unsubscribe()
        .await
        .expect("unsubscribe old deliver subject before retry");
    client.flush().await.expect("flush old unsubscribe");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s110.new".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs update deliver_subject while first delivery pending");
    let redelivered = tokio::time::timeout(Duration::from_secs(2), new_sub.next())
        .await
        .expect("deliver_subject force expiry redelivery timed out")
        .expect("deliver_subject force expiry new subscriber ended");
    assert_eq!(redelivered.payload.as_ref(), b"hello");
    observe("/jsz?consumers=1");
    let reply = redelivered
        .reply
        .clone()
        .expect("deliver_subject force expiry ACK reply subject");
    client
        .publish(reply, "+ACK".into())
        .await
        .expect("publish deliver_subject force expiry ACK");
    client
        .flush()
        .await
        .expect("flush deliver_subject force expiry ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_consumer_update_reserved_deliver_subject_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushupdatereserved",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create reserved deliver_subject stream");
    let _consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s111.old".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create reserved deliver_subject consumer");
    observe("/jsz?consumers=1");
    let rejected = stream
        .update_consumer::<async_nats::jetstream::consumer::push::Config>(
            async_nats::jetstream::consumer::push::Config {
                durable_name: Some("pusher".to_owned()),
                deliver_subject: "$JS.API.foo".to_owned(),
                filter_subject: "orders.>".to_owned(),
                deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
                ack_wait: Duration::from_secs(30),
                ..Default::default()
            },
        )
        .await;
    assert!(
        rejected.is_err(),
        "updating deliver_subject to a reserved JetStream API subject must be rejected"
    );
    observe("/jsz?consumers=1");
    let mut old_sub = client
        .subscribe("_INBOX.s111.old")
        .await
        .expect("official nats.rs subscribe old path after reserved rejection");
    client
        .flush()
        .await
        .expect("flush old path after rejection");
    wait_push_bound(monitor_port);
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = tokio::time::timeout(Duration::from_secs(2), old_sub.next())
        .await
        .expect("reserved deliver_subject old path delivery timed out")
        .expect("reserved deliver_subject old path ended");
    assert_eq!(message.payload.as_ref(), b"hello");
    observe("/jsz?consumers=1");
    let reply = message
        .reply
        .clone()
        .expect("reserved deliver_subject ACK reply subject");
    client
        .publish(reply, "+ACK".into())
        .await
        .expect("publish reserved deliver_subject ACK");
    client
        .flush()
        .await
        .expect("flush reserved deliver_subject ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_consumer_update_to_push_rejected_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullupdatetopush",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create pull->push rejection stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create pull->push rejection consumer");
    observe("/jsz?consumers=1");
    let rejected = stream
        .update_consumer::<async_nats::jetstream::consumer::push::Config>(
            async_nats::jetstream::consumer::push::Config {
                durable_name: Some("C1".to_owned()),
                deliver_subject: "_INBOX.s112.new".to_owned(),
                filter_subject: "orders.>".to_owned(),
                deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
                ack_wait: Duration::from_secs(30),
                ..Default::default()
            },
        )
        .await;
    assert!(
        rejected.is_err(),
        "updating a pull consumer to a push deliver_subject must be rejected"
    );
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = official_pull_any(&consumer).await;
    assert_eq!(message.payload.as_ref(), b"hello");
    official_ack(&client, &message).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_consumer_update_to_pull_rejected_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushupdatetopull",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push->pull rejection stream");
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("C1".to_owned()),
            deliver_subject: "_INBOX.s113.old".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push->pull rejection consumer");
    observe("/jsz?consumers=1");
    let rejected = stream
        .update_consumer::<async_nats::jetstream::consumer::pull::Config>(
            async_nats::jetstream::consumer::pull::Config {
                durable_name: Some("C1".to_owned()),
                filter_subject: "orders.>".to_owned(),
                deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
                ack_wait: Duration::from_secs(30),
                ..Default::default()
            },
        )
        .await;
    assert!(
        rejected.is_err(),
        "updating a push consumer to pull mode by omitting deliver_subject must be rejected"
    );
    observe("/jsz?consumers=1");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe original push messages after rejection");
    wait_push_bound(monitor_port);
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("push->pull rejection original push delivery timed out")
        .expect("push->pull rejection original push messages ended")
        .expect("push->pull rejection original push delivery error");
    assert_eq!(message.payload.as_ref(), b"hello");
    observe("/jsz?consumers=1");
    message
        .ack()
        .await
        .expect("ACK original push after rejected pull update");
    client.flush().await.expect("flush original push ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_consumer_update_deliver_subject_skip_exhausted_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushdeliverskipexhausted",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let mut new_sub = client
        .subscribe("_INBOX.s114.new")
        .await
        .expect("subscribe new inbox before exhausted deliver_subject update");
    client.flush().await.expect("flush new inbox subscription");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create skip exhausted stream");
    let _consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s114.old".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_deliver: 1,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create skip exhausted consumer");
    let mut old_sub = client
        .subscribe("_INBOX.s114.old")
        .await
        .expect("subscribe old inbox for max_deliver=1 pending");
    client.flush().await.expect("flush old inbox subscription");
    wait_push_bound(monitor_port);
    official_publish(&jetstream, "orders.new", b"hello").await;
    let first = tokio::time::timeout(Duration::from_secs(2), old_sub.next())
        .await
        .expect("max_deliver=1 first delivery timed out")
        .expect("max_deliver=1 old subscriber ended");
    assert_eq!(first.payload.as_ref(), b"hello");
    observe("/jsz?consumers=1");
    old_sub
        .unsubscribe()
        .await
        .expect("unsubscribe old inbox before deliver_subject update");
    client.flush().await.expect("flush old inbox unsubscribe");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s114.new".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_deliver: 1,
            ..Default::default()
        })
        .await
        .expect("update deliver_subject with max_deliver=1 pending");
    observe("/jsz?consumers=1");
    let skipped = tokio::time::timeout(Duration::from_millis(200), new_sub.next()).await;
    assert!(
        skipped.is_err(),
        "forceExpirePending must not redeliver a pending at max_deliver=1"
    );
    let reply = first
        .reply
        .clone()
        .expect("max_deliver=1 pending ACK reply subject");
    client
        .publish(reply, "+ACK".into())
        .await
        .expect("publish max_deliver=1 pending ACK after destination update");
    client
        .flush()
        .await
        .expect("flush max_deliver=1 pending ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_consumer_update_deliver_subject_force_expires_delayed_nak_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushdeliverdelayednak",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let mut new_sub = client
        .subscribe("_INBOX.s115.new")
        .await
        .expect("subscribe new inbox before delayed NAK destination update");
    client.flush().await.expect("flush new inbox subscription");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create delayed NAK update stream");
    let _consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s115.old".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create delayed NAK update consumer");
    let mut old_sub = client
        .subscribe("_INBOX.s115.old")
        .await
        .expect("subscribe old inbox for delayed NAK update");
    client.flush().await.expect("flush old inbox subscription");
    wait_push_bound(monitor_port);
    official_publish(&jetstream, "orders.new", b"hello").await;
    let first = tokio::time::timeout(Duration::from_secs(2), old_sub.next())
        .await
        .expect("delayed NAK first delivery timed out")
        .expect("delayed NAK old subscriber ended");
    assert_eq!(first.payload.as_ref(), b"hello");
    observe("/jsz?consumers=1");
    let old_reply = first
        .reply
        .clone()
        .expect("delayed NAK first reply subject");
    client
        .publish(old_reply, "-NAK {\"delay\":900000000}".into())
        .await
        .expect("publish delayed NAK on old inbox");
    client.flush().await.expect("flush delayed NAK");
    old_sub
        .unsubscribe()
        .await
        .expect("unsubscribe old inbox before destination update");
    client.flush().await.expect("flush old inbox unsubscribe");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s115.new".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("update deliver_subject while delayed NAK is queued");
    let redelivered = tokio::time::timeout(Duration::from_secs(3), new_sub.next())
        .await
        .expect("delayed NAK redelivery on new destination timed out")
        .expect("delayed NAK new subscriber ended");
    assert_eq!(redelivered.payload.as_ref(), b"hello");
    observe("/jsz?consumers=1");
    let reply = redelivered
        .reply
        .clone()
        .expect("delayed NAK redelivery ACK reply subject");
    client
        .publish(reply, "+ACK".into())
        .await
        .expect("publish delayed NAK redelivery ACK");
    client
        .flush()
        .await
        .expect("flush delayed NAK redelivery ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_consumer_update_max_ack_pending_decrease_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushupdatemaxackdecrease",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push decrease max_ack_pending stream");
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s116.deliver".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_ack_pending: 2,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push decrease max_ack_pending=2 consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe push decrease max_ack_pending");
    wait_push_bound(monitor_port);
    official_publish(&jetstream, "orders.new", b"one").await;
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("decrease max_ack_pending first delivery timed out")
        .expect("decrease max_ack_pending messages ended")
        .expect("decrease max_ack_pending first delivery error");
    assert_eq!(first.payload.as_ref(), b"one");
    official_publish(&jetstream, "orders.new", b"two").await;
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("decrease max_ack_pending second delivery timed out")
        .expect("decrease max_ack_pending messages ended")
        .expect("decrease max_ack_pending second delivery error");
    assert_eq!(second.payload.as_ref(), b"two");
    observe("/jsz?consumers=1");
    let _updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s116.deliver".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_ack_pending: 1,
            ..Default::default()
        })
        .await
        .expect("official nats.rs update push max_ack_pending to 1");
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"three").await;
    let blocked = tokio::time::timeout(Duration::from_millis(200), messages.next()).await;
    assert!(
        blocked.is_err(),
        "max_ack_pending=1 with two in-flight deliveries must block the third delivery"
    );
    first.ack().await.expect("ACK first pending after decrease");
    client
        .flush()
        .await
        .expect("flush first pending ACK after decrease");
    tokio::time::sleep(Duration::from_millis(100)).await;
    observe("/jsz?consumers=1");
    let still_blocked = tokio::time::timeout(Duration::from_millis(150), messages.next()).await;
    assert!(
        still_blocked.is_err(),
        "one remaining in-flight delivery at max_ack_pending=1 must still block the third"
    );
    second
        .ack()
        .await
        .expect("ACK second pending after decrease");
    client
        .flush()
        .await
        .expect("flush second pending ACK after decrease");
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("decrease max_ack_pending third delivery timed out after both ACKs")
        .expect("decrease max_ack_pending messages ended")
        .expect("decrease max_ack_pending third delivery error");
    assert_eq!(third.payload.as_ref(), b"three");
    observe("/jsz?consumers=1");
    third
        .ack()
        .await
        .expect("ACK third delivery after decrease");
    client
        .flush()
        .await
        .expect("flush third ACK after decrease");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_fetch_max_bytes_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullfetchmaxbytes",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create pull max_bytes stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create pull max_bytes consumer");
    official_publish(&jetstream, "orders.new", b"a").await;
    official_publish(&jetstream, "orders.new", b"b").await;
    official_publish(&jetstream, "orders.new", b"c").await;
    let mut fetch = consumer
        .fetch()
        .max_messages(5)
        .max_bytes(130)
        .expires(Duration::from_secs(1))
        .messages()
        .await
        .expect("official nats.rs fetch max_bytes=130");
    let first = tokio::time::timeout(Duration::from_secs(2), fetch.next())
        .await
        .expect("pull max_bytes first fetch timed out")
        .expect("pull max_bytes fetch ended before first message")
        .expect("pull max_bytes first message error");
    assert_eq!(first.payload.as_ref(), b"a");
    let second = tokio::time::timeout(Duration::from_secs(2), fetch.next())
        .await
        .expect("pull max_bytes second fetch timed out")
        .expect("pull max_bytes fetch ended before second message")
        .expect("pull max_bytes second message error");
    assert_eq!(second.payload.as_ref(), b"b");
    let rejected = tokio::time::timeout(Duration::from_secs(2), fetch.next())
        .await
        .expect("pull max_bytes over-size status timed out")
        .expect("pull max_bytes fetch ended before over-size status");
    assert!(
        rejected.is_err(),
        "third message exceeding remaining max_bytes must terminate fetch with an error status"
    );
    observe("/jsz?consumers=1");
    first.ack().await.expect("pull max_bytes first ACK");
    second.ack().await.expect("pull max_bytes second ACK");
    client.flush().await.expect("flush pull max_bytes ACKs");
    tokio::time::sleep(Duration::from_millis(100)).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_fetch_max_bytes_waiting_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullwaitmaxbytes",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create waiting pull max_bytes stream");
    let _consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create waiting pull max_bytes consumer");
    let inbox = client.new_inbox();
    let mut replies = client
        .subscribe(inbox.clone())
        .await
        .expect("subscribe waiting max_bytes request inbox");
    client.flush().await.expect("flush waiting max_bytes inbox");
    let request = serde_json::json!({
        "batch": 5,
        "max_bytes": 130,
        "expires": 3_000_000_000u64
    });
    client
        .publish_with_reply(
            "$JS.API.CONSUMER.MSG.NEXT.ORDERS.C1",
            inbox,
            request.to_string().into(),
        )
        .await
        .expect("publish official nats.rs waiting max_bytes pull request");
    client.flush().await.expect("flush waiting max_bytes pull");
    tokio::time::sleep(Duration::from_millis(50)).await;
    official_publish(&jetstream, "orders.new", b"a").await;
    let first = tokio::time::timeout(Duration::from_secs(2), replies.next())
        .await
        .expect("waiting max_bytes first delivery timed out")
        .expect("waiting max_bytes replies ended before first message");
    assert_eq!(first.payload.as_ref(), b"a");
    assert!(first.status.is_none());
    official_publish(&jetstream, "orders.new", b"b").await;
    let second = tokio::time::timeout(Duration::from_secs(2), replies.next())
        .await
        .expect("waiting max_bytes second delivery timed out")
        .expect("waiting max_bytes replies ended before second message");
    assert_eq!(second.payload.as_ref(), b"b");
    assert!(second.status.is_none());
    official_publish(&jetstream, "orders.new", b"c").await;
    let rejected = tokio::time::timeout(Duration::from_secs(2), replies.next())
        .await
        .expect("waiting max_bytes over-size status timed out")
        .expect("waiting max_bytes replies ended before over-size status");
    assert_eq!(
        rejected.status,
        Some(async_nats::StatusCode::REQUEST_TERMINATED),
        "third message exceeding remaining max_bytes must emit 409 status"
    );
    let rejected_headers = rejected
        .headers
        .as_ref()
        .expect("waiting max_bytes oversize status headers");
    assert_eq!(
        rejected_headers
            .get("Nats-Pending-Messages")
            .map(|value| value.as_str()),
        Some("3")
    );
    assert_eq!(
        rejected_headers
            .get("Nats-Pending-Bytes")
            .map(|value| value.as_str()),
        Some("18")
    );
    observe("/jsz?consumers=1");
    let first_reply = first
        .reply
        .clone()
        .expect("waiting max_bytes first ACK reply");
    let second_reply = second
        .reply
        .clone()
        .expect("waiting max_bytes second ACK reply");
    client
        .publish(first_reply, "+ACK".into())
        .await
        .expect("waiting max_bytes first ACK");
    client
        .publish(second_reply, "+ACK".into())
        .await
        .expect("waiting max_bytes second ACK");
    client.flush().await.expect("flush waiting max_bytes ACKs");
    tokio::time::sleep(Duration::from_millis(100)).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_waiting_pending_bytes_status_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullwaitbytesstatus",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create waiting bytes status stream");
    let _consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create waiting bytes status consumer");
    let timeout_inbox = client.new_inbox();
    let mut timeout_replies = client
        .subscribe(timeout_inbox.clone())
        .await
        .expect("subscribe waiting pending bytes timeout inbox");
    client
        .flush()
        .await
        .expect("flush timeout inbox subscription");
    client
        .publish_with_reply(
            "$JS.API.CONSUMER.MSG.NEXT.ORDERS.C1",
            timeout_inbox,
            serde_json::json!({
                "batch": 5,
                "max_bytes": 130,
                "expires": 150_000_000u64
            })
            .to_string()
            .into(),
        )
        .await
        .expect("publish max_bytes timeout request");
    let timed_out = tokio::time::timeout(Duration::from_secs(2), timeout_replies.next())
        .await
        .expect("max_bytes timeout status timed out")
        .expect("max_bytes timeout replies ended");
    assert_eq!(timed_out.status, Some(async_nats::StatusCode::TIMEOUT));
    let timeout_headers = timed_out
        .headers
        .as_ref()
        .expect("max_bytes timeout status headers");
    assert_eq!(
        timeout_headers
            .get("Nats-Pending-Messages")
            .map(|value| value.as_str()),
        Some("5")
    );
    assert_eq!(
        timeout_headers
            .get("Nats-Pending-Bytes")
            .map(|value| value.as_str()),
        Some("130")
    );
    observe("/jsz?consumers=1");
    let heartbeat_inbox = client.new_inbox();
    let mut heartbeat_replies = client
        .subscribe(heartbeat_inbox.clone())
        .await
        .expect("subscribe waiting pending bytes heartbeat inbox");
    client
        .flush()
        .await
        .expect("flush heartbeat inbox subscription");
    client
        .publish_with_reply(
            "$JS.API.CONSUMER.MSG.NEXT.ORDERS.C1",
            heartbeat_inbox,
            serde_json::json!({
                "batch": 4,
                "max_bytes": 100,
                "expires": 1_000_000_000u64,
                "idle_heartbeat": 100_000_000u64
            })
            .to_string()
            .into(),
        )
        .await
        .expect("publish max_bytes heartbeat request");
    let heartbeat = tokio::time::timeout(Duration::from_secs(2), heartbeat_replies.next())
        .await
        .expect("max_bytes idle heartbeat status timed out")
        .expect("max_bytes idle heartbeat replies ended");
    assert_eq!(
        heartbeat.status,
        Some(async_nats::StatusCode::IDLE_HEARTBEAT)
    );
    let heartbeat_headers = heartbeat
        .headers
        .as_ref()
        .expect("max_bytes heartbeat status headers");
    assert_eq!(
        heartbeat_headers
            .get("Nats-Last-Consumer")
            .map(|value| value.as_str()),
        Some("0")
    );
    assert_eq!(
        heartbeat_headers
            .get("Nats-Last-Stream")
            .map(|value| value.as_str()),
        Some("0")
    );
    assert!(heartbeat_headers.get("Nats-Pending-Messages").is_none());
    assert!(heartbeat_headers.get("Nats-Pending-Bytes").is_none());
    observe("/jsz?consumers=1");
    events
}

async fn official_raw_pull_status(
    client: &async_nats::Client,
    consumer_subject: &'static str,
    request: Value,
) -> async_nats::Message {
    let inbox = client.new_inbox();
    let mut replies = client
        .subscribe(inbox.clone())
        .await
        .expect("subscribe raw pull status inbox");
    client.flush().await.expect("flush raw pull status inbox");
    client
        .publish_with_reply(consumer_subject, inbox, request.to_string().into())
        .await
        .expect("publish raw pull request");
    client.flush().await.expect("flush raw pull request");
    tokio::time::timeout(Duration::from_secs(2), replies.next())
        .await
        .expect("raw pull status timed out")
        .expect("raw pull status replies ended")
}

async fn run_official_pull_max_request_limits_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullmaxrequestlimits",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create pull max_request limits stream");
    let _consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_batch: 2,
            max_bytes: 200,
            max_expires: Duration::from_millis(500),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create pull max_request limits consumer");
    let subject = "$JS.API.CONSUMER.MSG.NEXT.ORDERS.C1";
    let batch_rejected = official_raw_pull_status(
        &client,
        subject,
        json!({"batch":3,"max_bytes":100,"expires":100_000_000u64}),
    )
    .await;
    assert_eq!(
        batch_rejected.status,
        Some(async_nats::StatusCode::REQUEST_TERMINATED)
    );
    assert_eq!(
        batch_rejected.description.as_deref(),
        Some("Exceeded MaxRequestBatch of 2")
    );
    observe("/jsz?consumers=1");
    let bytes_rejected = official_raw_pull_status(
        &client,
        subject,
        json!({"batch":2,"max_bytes":201,"expires":100_000_000u64}),
    )
    .await;
    assert_eq!(
        bytes_rejected.status,
        Some(async_nats::StatusCode::REQUEST_TERMINATED)
    );
    assert_eq!(
        bytes_rejected.description.as_deref(),
        Some("Exceeded MaxRequestMaxBytes of 200")
    );
    observe("/jsz?consumers=1");
    let expires_rejected = official_raw_pull_status(
        &client,
        subject,
        json!({"batch":2,"max_bytes":100,"expires":600_000_000u64}),
    )
    .await;
    assert_eq!(
        expires_rejected.status,
        Some(async_nats::StatusCode::REQUEST_TERMINATED)
    );
    assert_eq!(
        expires_rejected.description.as_deref(),
        Some("Exceeded MaxRequestExpires of 500ms")
    );
    observe("/jsz?consumers=1");
    let boundary = official_raw_pull_status(
        &client,
        subject,
        json!({"batch":2,"max_bytes":200,"expires":500_000_000u64}),
    )
    .await;
    assert_eq!(boundary.status, Some(async_nats::StatusCode::TIMEOUT));
    let headers = boundary
        .headers
        .as_ref()
        .expect("max_request boundary timeout headers");
    assert_eq!(
        headers
            .get("Nats-Pending-Messages")
            .map(|value| value.as_str()),
        Some("2")
    );
    assert_eq!(
        headers
            .get("Nats-Pending-Bytes")
            .map(|value| value.as_str()),
        Some("200")
    );
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_waiting_heartbeat_after_delivery_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullhbdelivered",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create delivered heartbeat stream");
    let _consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create delivered heartbeat consumer");
    official_publish(&jetstream, "orders.new", b"a").await;
    official_publish(&jetstream, "orders.new", b"b").await;
    let inbox = client.new_inbox();
    let mut replies = client
        .subscribe(inbox.clone())
        .await
        .expect("subscribe delivered heartbeat inbox");
    client
        .flush()
        .await
        .expect("flush delivered heartbeat inbox");
    client
        .publish_with_reply(
            "$JS.API.CONSUMER.MSG.NEXT.ORDERS.C1",
            inbox,
            serde_json::json!({
                "batch": 3,
                "max_bytes": 200,
                "expires": 1_000_000_000u64,
                "idle_heartbeat": 100_000_000u64
            })
            .to_string()
            .into(),
        )
        .await
        .expect("publish delivered heartbeat request");
    client
        .flush()
        .await
        .expect("flush delivered heartbeat request");
    let first = tokio::time::timeout(Duration::from_secs(2), replies.next())
        .await
        .expect("delivered heartbeat first message timed out")
        .expect("delivered heartbeat replies ended before first");
    assert_eq!(first.payload.as_ref(), b"a");
    assert!(first.status.is_none());
    let second = tokio::time::timeout(Duration::from_secs(2), replies.next())
        .await
        .expect("delivered heartbeat second message timed out")
        .expect("delivered heartbeat replies ended before second");
    assert_eq!(second.payload.as_ref(), b"b");
    assert!(second.status.is_none());
    observe("/jsz?consumers=1");
    let heartbeat = tokio::time::timeout(Duration::from_secs(2), replies.next())
        .await
        .expect("delivered heartbeat status timed out")
        .expect("delivered heartbeat replies ended before heartbeat");
    assert_eq!(
        heartbeat.status,
        Some(async_nats::StatusCode::IDLE_HEARTBEAT)
    );
    let heartbeat_headers = heartbeat
        .headers
        .as_ref()
        .expect("delivered heartbeat headers");
    assert_eq!(
        heartbeat_headers
            .get("Nats-Last-Consumer")
            .map(|value| value.as_str()),
        Some("2")
    );
    assert_eq!(
        heartbeat_headers
            .get("Nats-Last-Stream")
            .map(|value| value.as_str()),
        Some("2")
    );
    assert!(heartbeat_headers.get("Nats-Pending-Messages").is_none());
    assert!(heartbeat_headers.get("Nats-Pending-Bytes").is_none());
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"c").await;
    let third = tokio::time::timeout(Duration::from_secs(2), replies.next())
        .await
        .expect("delivered heartbeat third message timed out")
        .expect("delivered heartbeat replies ended before third");
    assert_eq!(third.payload.as_ref(), b"c");
    assert!(third.status.is_none());
    observe("/jsz?consumers=1");
    for message in [&first, &second, &third] {
        let reply = message
            .reply
            .clone()
            .expect("delivered heartbeat ACK reply subject");
        client
            .publish(reply, "+ACK".into())
            .await
            .expect("publish delivered heartbeat ACK");
    }
    client
        .flush()
        .await
        .expect("flush delivered heartbeat ACKs");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_update_max_request_limits_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullupdatereqlimits",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create pull update max_request stream");
    let _consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_batch: 2,
            max_bytes: 200,
            max_expires: Duration::from_millis(500),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create pull update max_request consumer");
    let mut updated: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_batch: 5,
            max_bytes: 300,
            max_expires: Duration::from_secs(1),
            ..Default::default()
        })
        .await
        .expect("official nats.rs update pull max_request limits 2/200/500ms to5/300/1s");
    observe("/jsz?consumers=1");
    let updated_info = updated.info().await.expect("get updated max_request info");
    assert_eq!(updated_info.config.max_batch, 5);
    assert_eq!(updated_info.config.max_bytes, 300);
    assert_eq!(updated_info.config.max_expires, Duration::from_secs(1));
    let subject = "$JS.API.CONSUMER.MSG.NEXT.ORDERS.C1";
    let allowed = official_raw_pull_status(
        &client,
        subject,
        json!({"batch":3,"max_bytes":100,"expires":100_000_000u64}),
    )
    .await;
    assert_eq!(allowed.status, Some(async_nats::StatusCode::TIMEOUT));
    let allowed_headers = allowed
        .headers
        .as_ref()
        .expect("updated allowed batch timeout headers");
    assert_eq!(
        allowed_headers
            .get("Nats-Pending-Messages")
            .map(|value| value.as_str()),
        Some("3")
    );
    assert_eq!(
        allowed_headers
            .get("Nats-Pending-Bytes")
            .map(|value| value.as_str()),
        Some("100")
    );
    observe("/jsz?consumers=1");
    let batch_rejected = official_raw_pull_status(
        &client,
        subject,
        json!({"batch":6,"max_bytes":100,"expires":100_000_000u64}),
    )
    .await;
    assert_eq!(
        batch_rejected.description.as_deref(),
        Some("Exceeded MaxRequestBatch of 5")
    );
    observe("/jsz?consumers=1");
    let bytes_rejected = official_raw_pull_status(
        &client,
        subject,
        json!({"batch":5,"max_bytes":301,"expires":100_000_000u64}),
    )
    .await;
    assert_eq!(
        bytes_rejected.description.as_deref(),
        Some("Exceeded MaxRequestMaxBytes of 300")
    );
    observe("/jsz?consumers=1");
    let expires_rejected = official_raw_pull_status(
        &client,
        subject,
        json!({"batch":5,"max_bytes":300,"expires":1_500_000_000u64}),
    )
    .await;
    assert_eq!(
        expires_rejected.description.as_deref(),
        Some("Exceeded MaxRequestExpires of 1s")
    );
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_update_clears_max_request_limits_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullclearreqlimits",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create clear max_request stream");
    let _consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_batch: 2,
            max_bytes: 200,
            max_expires: Duration::from_millis(500),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create clear max_request consumer");
    let mut updated: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs clear pull max_request limits");
    let updated_info = updated.info().await.expect("get cleared max_request info");
    assert_eq!(updated_info.config.max_batch, 0);
    assert_eq!(updated_info.config.max_bytes, 0);
    assert_eq!(updated_info.config.max_expires, Duration::ZERO);
    observe("/jsz?consumers=1");
    let allowed = official_raw_pull_status(
        &client,
        "$JS.API.CONSUMER.MSG.NEXT.ORDERS.C1",
        json!({"batch":4,"max_bytes":250,"expires":800_000_000u64}),
    )
    .await;
    assert_eq!(allowed.status, Some(async_nats::StatusCode::TIMEOUT));
    let headers = allowed
        .headers
        .as_ref()
        .expect("cleared max_request timeout headers");
    assert_eq!(
        headers
            .get("Nats-Pending-Messages")
            .map(|value| value.as_str()),
        Some("4")
    );
    assert_eq!(
        headers
            .get("Nats-Pending-Bytes")
            .map(|value| value.as_str()),
        Some("250")
    );
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_update_clears_headers_only_description_metadata_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullclearfields",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create clear consumer fields stream");
    let mut metadata = std::collections::HashMap::new();
    metadata.insert("env".to_owned(), "before".to_owned());
    let _consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            headers_only: true,
            description: Some("before".to_owned()),
            metadata,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create clear consumer fields consumer");
    let mut updated: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            headers_only: false,
            description: None,
            metadata: Default::default(),
            ..Default::default()
        })
        .await
        .expect("official nats.rs clear headers_only description metadata");
    let updated_info = updated
        .info()
        .await
        .expect("get cleared consumer fields info");
    assert!(!updated_info.config.headers_only);
    assert!(
        updated_info
            .config
            .description
            .as_deref()
            .unwrap_or_default()
            .is_empty()
    );
    assert!(!updated_info.config.metadata.contains_key("env"));
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = official_pull_any(&updated).await;
    assert_eq!(message.payload.as_ref(), b"hello");
    assert!(
        message
            .headers
            .as_ref()
            .is_none_or(|headers| headers.is_empty())
    );
    observe("/jsz?consumers=1");
    official_ack(&client, &message).await;
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_filter_subjects_array_update_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullfilterarrayupdate",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create filter array update stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    official_publish(&jetstream, "orders.b", b"b").await;
    official_publish(&jetstream, "orders.c", b"c").await;
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subjects: vec!["orders.a".to_owned()],
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create filter array update consumer");
    let first = official_pull_any(&consumer).await;
    assert_eq!(first.payload.as_ref(), b"a");
    official_ack(&client, &first).await;
    observe("/jsz?consumers=1");
    let updated: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subjects: vec!["orders.b".to_owned(), "orders.c".to_owned()],
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs update filter_subjects a→b,c");
    observe("/jsz?consumers=1");
    let second = official_pull_any(&updated).await;
    assert_eq!(second.payload.as_ref(), b"b");
    official_ack(&client, &second).await;
    let third = official_pull_any(&updated).await;
    assert_eq!(third.payload.as_ref(), b"c");
    official_ack(&client, &third).await;
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_filter_subjects_array_update_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushfilterarrayupdate",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push filter array stream");
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s126.deliver".to_owned(),
            filter_subjects: vec!["orders.a".to_owned()],
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push filter array consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe push filter array messages");
    wait_push_bound(monitor_port);
    official_publish(&jetstream, "orders.a", b"a").await;
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("push filter array first delivery timed out")
        .expect("push filter array messages ended before first")
        .expect("push filter array first delivery error");
    assert_eq!(first.payload.as_ref(), b"a");
    first.ack().await.expect("push filter array ACK a");
    client.flush().await.expect("flush push filter array ACK a");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.b", b"b").await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    official_publish(&jetstream, "orders.c", b"c").await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let extra = tokio::time::timeout(Duration::from_millis(150), messages.next()).await;
    assert!(
        extra.is_err(),
        "nonmatching b,c must not be pushed under filter_subjects [orders.a]"
    );
    let _updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s126.deliver".to_owned(),
            filter_subjects: vec!["orders.b".to_owned(), "orders.c".to_owned()],
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs push update filter_subjects a→b,c");
    observe("/jsz?consumers=1");
    let no_signal = tokio::time::timeout(Duration::from_millis(150), messages.next()).await;
    assert!(
        no_signal.is_err(),
        "filter update alone must not wake historical b,c before any matching new publish"
    );
    official_publish(&jetstream, "orders.c", b"d").await;
    for expected in [b"b".as_slice(), b"c".as_slice(), b"d".as_slice()] {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("push filter array refill delivery timed out")
            .expect("push filter array messages ended before completion")
            .expect("push filter array delivery error");
        assert_eq!(message.payload.as_ref(), expected);
        message.ack().await.expect("push filter array ACK b/c/d");
        client.flush().await.expect("flush push filter array ACK");
    }
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_update_all_reserved_prefixes_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushallreserved",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create all reserved prefixes stream");
    let _consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s127.old".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create all reserved prefixes consumer");
    observe("/jsz?consumers=1");
    for target in [
        "_R_.foo",
        "_GR_.foo",
        "$GR.foo",
        "$JS.ACK.foo",
        "$JS.FC.foo",
        "$JS.SNAPSHOT.foo",
        "$JS.EVENT.foo",
        "$JS.domain.API.foo",
    ] {
        let rejected = stream
            .update_consumer::<async_nats::jetstream::consumer::push::Config>(
                async_nats::jetstream::consumer::push::Config {
                    durable_name: Some("pusher".to_owned()),
                    deliver_subject: target.to_owned(),
                    filter_subject: "orders.>".to_owned(),
                    deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
                    ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                    replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
                    ack_wait: Duration::from_secs(30),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            rejected.is_err(),
            "reserved deliver_subject {target} must be rejected on update"
        );
    }
    observe("/jsz?consumers=1");
    let mut old_sub = client
        .subscribe("_INBOX.s127.old")
        .await
        .expect("official nats.rs subscribe old path after all reserved rejections");
    client.flush().await.expect("flush old path subscription");
    wait_push_bound(monitor_port);
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = tokio::time::timeout(Duration::from_secs(2), old_sub.next())
        .await
        .expect("all reserved prefixes old path delivery timed out")
        .expect("all reserved prefixes old subscriber ended");
    assert_eq!(message.payload.as_ref(), b"hello");
    observe("/jsz?consumers=1");
    let reply = message
        .reply
        .clone()
        .expect("all reserved prefixes ACK reply subject");
    client
        .publish(reply, "+ACK".into())
        .await
        .expect("all reserved prefixes publish ACK");
    client
        .flush()
        .await
        .expect("all reserved prefixes flush ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_update_clears_headers_only_description_metadata_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpushclearfields",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push clear fields stream");
    let mut metadata = std::collections::HashMap::new();
    metadata.insert("env".to_owned(), "before".to_owned());
    let _consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s128.deliver".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            headers_only: true,
            description: Some("before".to_owned()),
            metadata,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create push clear fields consumer");
    let mut updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("pusher".to_owned()),
            deliver_subject: "_INBOX.s128.deliver".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            headers_only: false,
            description: None,
            metadata: Default::default(),
            ..Default::default()
        })
        .await
        .expect("official nats.rs push clear headers_only description metadata");
    let updated_info = updated.info().await.expect("get push cleared fields info");
    assert!(!updated_info.config.headers_only);
    assert!(
        updated_info
            .config
            .description
            .as_deref()
            .unwrap_or_default()
            .is_empty()
    );
    assert!(!updated_info.config.metadata.contains_key("env"));
    observe("/jsz?consumers=1");
    let mut messages = updated
        .messages()
        .await
        .expect("official nats.rs subscribe updated push messages");
    wait_push_bound(monitor_port);
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("push cleared fields delivery timed out")
        .expect("push cleared fields messages ended")
        .expect("push cleared fields delivery error");
    assert_eq!(message.payload.as_ref(), b"hello");
    assert!(
        message
            .headers
            .as_ref()
            .is_none_or(|headers| headers.is_empty())
    );
    observe("/jsz?consumers=1");
    message.ack().await.expect("push cleared fields ACK hello");
    client.flush().await.expect("flush push cleared fields ACK");
    wait_push_acks(monitor_port);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_filter_subjects_clear_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullfilterclear",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create filter clear stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    official_publish(&jetstream, "orders.b", b"b").await;
    official_publish(&jetstream, "orders.c", b"c").await;
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subjects: vec!["orders.a".to_owned()],
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create filter clear consumer");
    let first = official_pull_any(&consumer).await;
    assert_eq!(first.payload.as_ref(), b"a");
    official_ack(&client, &first).await;
    observe("/jsz?consumers=1");
    let updated: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs clear pull filter_subjects");
    observe("/jsz?consumers=1");
    for expected in [b"b".as_slice(), b"c".as_slice()] {
        let message = official_pull_any(&updated).await;
        assert_eq!(message.payload.as_ref(), expected);
        official_ack(&client, &message).await;
    }
    observe("/jsz?consumers=1");
    events
}

async fn run_official_push_update_rate_sample_inactive_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullupdatesettings",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create settings update stream");
    let _consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("C1".to_owned()),
            deliver_subject: "_INBOX.s130.deliver".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 8_000,
            sample_frequency: 10,
            inactive_threshold: Duration::from_secs(10),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create settings update consumer");
    let mut updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("C1".to_owned()),
            deliver_subject: "_INBOX.s130.deliver".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 16_000,
            sample_frequency: 50,
            inactive_threshold: Duration::from_secs(20),
            ..Default::default()
        })
        .await
        .expect("official nats.rs update rate_limit/sample_frequency/inactive_threshold");
    let info = updated.info().await.expect("get updated settings info");
    assert_eq!(info.config.rate_limit, 16_000);
    assert_eq!(info.config.sample_frequency, 50);
    assert_eq!(info.config.inactive_threshold, Duration::from_secs(20));
    observe("/jsz?consumers=1");
    let mut cleared: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("C1".to_owned()),
            deliver_subject: "_INBOX.s130.deliver".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs clear updated settings");
    let cleared_info = cleared.info().await.expect("cleared settings info");
    assert_eq!(cleared_info.config.rate_limit, 0);
    assert_eq!(cleared_info.config.sample_frequency, 0);
    assert_eq!(cleared_info.config.inactive_threshold, Duration::ZERO);
    observe("/jsz?consumers=1");
    events
}

async fn run_official_pull_rate_limit_create_rejection_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullratelimitreject",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create pull rate limit stream");
    let rejected = stream
        .create_consumer::<async_nats::jetstream::consumer::pull::Config>(
            async_nats::jetstream::consumer::pull::Config {
                durable_name: Some("C1".to_owned()),
                filter_subject: "orders.>".to_owned(),
                deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
                ack_wait: Duration::from_secs(30),
                rate_limit: 8_000,
                ..Default::default()
            },
        )
        .await;
    assert!(
        rejected.is_err(),
        "pull consumer creation with rate_limit must be rejected"
    );
    observe("/jsz?consumers=1");
    let mut consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create pull consumer without rate limit");
    assert_eq!(
        consumer
            .info()
            .await
            .expect("pull no-rate info")
            .config
            .rate_limit,
        0
    );
    observe("/jsz?consumers=1");
    let rejected_update = stream
        .update_consumer::<async_nats::jetstream::consumer::pull::Config>(
            async_nats::jetstream::consumer::pull::Config {
                durable_name: Some("C1".to_owned()),
                filter_subject: "orders.>".to_owned(),
                deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
                ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
                replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
                ack_wait: Duration::from_secs(30),
                rate_limit: 8_000,
                ..Default::default()
            },
        )
        .await;
    assert!(
        rejected_update.is_err(),
        "updating existing pull consumer with rate_limit must be rejected"
    );
    assert_eq!(
        consumer
            .info()
            .await
            .expect("pull rate still zero info")
            .config
            .rate_limit,
        0
    );
    observe("/jsz?consumers=1");
    events
}

async fn run_official_inactive_threshold_expiry_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialinactiveephemeral",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create inactive threshold stream");
    let mut ephemeral: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            name: Some("E1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            inactive_threshold: Duration::from_secs(1),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create expiring ephemeral consumer");
    let mut durable: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("D1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            inactive_threshold: Duration::from_secs(1),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create durable inactive-threshold consumer");
    tokio::time::sleep(Duration::from_millis(3000)).await;
    assert!(
        ephemeral.info().await.is_err(),
        "ephemeral consumer must expire after inactive_threshold"
    );
    assert!(
        durable.info().await.is_err(),
        "durable consumer with explicit inactive_threshold must also expire"
    );
    observe("/jsz?consumers=1");
    events
}

async fn run_official_inactive_pull_request_refresh_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialinactiverefresh",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create request refresh stream");
    let mut consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            name: Some("E2".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            inactive_threshold: Duration::from_secs(1),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create request refresh consumer");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let inbox = "_INBOX.s133.reply";
    let _replies = client
        .subscribe(inbox)
        .await
        .expect("subscribe refresh reply");
    client
        .publish_with_reply(
            "$JS.API.CONSUMER.MSG.NEXT.ORDERS.E2",
            inbox,
            r#"{"batch":1,"expires":2000000000}"#.into(),
        )
        .await
        .expect("publish waiting pull request");
    client.flush().await.expect("flush waiting pull request");
    tokio::time::sleep(Duration::from_millis(700)).await;
    consumer
        .info()
        .await
        .expect("pull request must refresh inactivity before original deadline");
    observe("/jsz?consumers=1");
    events
}

async fn run_official_inactive_ack_refresh_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialinactiveackrefresh",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create ACK refresh stream");
    official_publish(&jetstream, "orders.ack", b"hello").await;
    let mut consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            name: Some("P3".to_owned()),
            deliver_subject: "_INBOX.s134.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            inactive_threshold: Duration::from_secs(1),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create ACK refresh consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("official nats.rs subscribe ACK refresh messages");
    wait_push_bound(monitor_port);
    let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("ACK refresh message delivery timed out")
        .expect("ACK refresh messages ended")
        .expect("ACK refresh delivery error");
    assert_eq!(message.payload.as_ref(), b"hello");
    tokio::time::sleep(Duration::from_millis(600)).await;
    message.ack().await.expect("ACK refresh hello");
    client.flush().await.expect("flush ACK refresh hello");
    wait_push_acks(monitor_port);
    tokio::time::sleep(Duration::from_millis(700)).await;
    consumer
        .info()
        .await
        .expect("ACK must refresh inactivity beyond one second from delivery");
    observe("/jsz?consumers=1");
    events
}

async fn run_official_inactive_timeout_refresh_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialinactivetimeoutrefresh",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create timeout refresh stream");
    let mut consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            name: Some("E5".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            inactive_threshold: Duration::from_secs(2),
            ..Default::default()
        })
        .await
        .expect("official nats.rs create timeout refresh consumer");
    let inbox = "_INBOX.s135.reply";
    let mut replies = client
        .subscribe(inbox)
        .await
        .expect("subscribe timeout refresh reply");
    client
        .publish_with_reply(
            "$JS.API.CONSUMER.MSG.NEXT.ORDERS.E5",
            inbox,
            r#"{"batch":1,"expires":1200000000}"#.into(),
        )
        .await
        .expect("publish expiring pull request");
    client.flush().await.expect("flush expiring pull request");
    let response = tokio::time::timeout(Duration::from_secs(2), replies.next())
        .await
        .expect("timeout refresh response deadline")
        .expect("timeout refresh replies ended");
    let _ = response;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    consumer
        .info()
        .await
        .expect("expired pull request must refresh inactivity beyond threshold from creation");
    observe("/jsz?consumers=1");
    events
}

async fn run_official_default_inactive_threshold_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialdefaultinactive",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create stream");
    let mut ephemeral: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            name: Some("E6".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            inactive_threshold: Duration::from_secs(20),
            ..Default::default()
        })
        .await
        .expect("create default ephemeral");
    let mut durable: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("D6".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            inactive_threshold: Duration::from_secs(20),
            ..Default::default()
        })
        .await
        .expect("create default durable");
    let _cleared_ephemeral: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            name: Some("E6".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("clear ephemeral threshold");
    let _cleared_durable: async_nats::jetstream::consumer::PullConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("D6".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("clear durable threshold");
    tokio::time::sleep(Duration::from_millis(6500)).await;
    assert!(
        ephemeral.info().await.is_err(),
        "ephemeral without explicit threshold must expire using 5s default"
    );
    durable
        .info()
        .await
        .expect("durable without threshold must remain");
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_inactive_update_restart_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialinactiveupdaterestart",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("stream");
    let _consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("D7".to_owned()),
            deliver_subject: "_INBOX.s137.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create D7 without threshold");
    tokio::time::sleep(Duration::from_millis(700)).await;
    let mut updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("D7".to_owned()),
            deliver_subject: "_INBOX.s137.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            inactive_threshold: Duration::from_secs(1),
            ..Default::default()
        })
        .await
        .expect("set D7 threshold1s");
    tokio::time::sleep(Duration::from_millis(600)).await;
    updated
        .info()
        .await
        .expect("threshold update must restart one-second deadline at update time");
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_burst_pacing_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitpace",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create rate stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    official_publish(&jetstream, "orders.b", b"b").await;
    official_publish(&jetstream, "orders.c", b"c").await;
    official_publish(&jetstream, "orders.d", b"d").await;
    official_publish(&jetstream, "orders.e", b"e").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R8".to_owned()),
            deliver_subject: "_INBOX.s138.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 4_000,
            ..Default::default()
        })
        .await
        .expect("create rate consumer");
    let mut messages = consumer.messages().await.expect("subscribe rate messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first rate message timeout")
        .expect("rate messages ended")
        .expect("first rate error");
    let first_at = tokio::time::Instant::now();
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second rate message timeout")
        .expect("rate messages ended")
        .expect("second rate error");
    let gap = first_at.elapsed();
    let second_at = tokio::time::Instant::now();
    assert_eq!(first.payload.as_ref(), b"a");
    assert_eq!(second.payload.as_ref(), b"b");
    assert!(
        gap >= Duration::from_millis(45),
        "rate_limit 4000bps burst70 expected >=45ms gap between two deliveries, got {gap:?}"
    );
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("third rate message timeout")
        .expect("rate messages ended")
        .expect("third rate error");
    let gap2 = second_at.elapsed();
    assert_eq!(third.payload.as_ref(), b"c");
    assert!(
        gap2 >= Duration::from_millis(25),
        "sequential multi-message pacing expected third >=25ms after second at4000bps,busrt70, got {gap2:?}"
    );
    let third_at = tokio::time::Instant::now();
    let fourth = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("fourth rate message timeout")
        .expect("rate messages ended")
        .expect("fourth rate error");
    let gap3 = third_at.elapsed();
    assert_eq!(fourth.payload.as_ref(), b"d");
    assert!(
        gap3 >= Duration::from_millis(25),
        "fourth message pacing expected >=25ms after third, got {gap3:?}"
    );
    let fourth_at = tokio::time::Instant::now();
    let fifth = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("fifth rate message timeout")
        .expect("rate messages ended")
        .expect("fifth rate error");
    let gap4 = fourth_at.elapsed();
    assert_eq!(fifth.payload.as_ref(), b"e");
    assert!(
        gap4 >= Duration::from_millis(25),
        "fifth message pacing expected >=25ms after fourth, got {gap4:?}"
    );
    first.ack().await.expect("ack first rate message");
    second.ack().await.expect("ack second rate message");
    third.ack().await.expect("ack third rate message");
    fourth.ack().await.expect("ack fourth rate message");
    fifth.ack().await.expect("ack fifth rate message");
    client.flush().await.expect("flush rate acks");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_redelivery_pacing_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitredeliver",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create rate redelivery stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R9".to_owned()),
            deliver_subject: "_INBOX.s139.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 4_000,
            ..Default::default()
        })
        .await
        .expect("create rate redelivery consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe rate redelivery messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first redelivery timeout")
        .expect("rate redelivery messages ended")
        .expect("first redelivery error");
    assert_eq!(first.payload.as_ref(), b"a");
    first
        .ack_with(async_nats::jetstream::AckKind::Nak(None))
        .await
        .expect("NAK rate message");
    let nak_at = tokio::time::Instant::now();
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second redelivery timeout")
        .expect("rate redelivery messages ended")
        .expect("second redelivery error");
    let gap = nak_at.elapsed();
    assert_eq!(second.payload.as_ref(), b"a");
    assert!(
        gap >= Duration::from_millis(45),
        "rate_limit redelivery expected >=45ms pacing after consuming burst, got {gap:?}"
    );
    second.ack().await.expect("ack redelivery");
    client.flush().await.expect("flush redelivery ack");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_ackwait_pacing_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitackwait",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create ackwait rate stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R10".to_owned()),
            deliver_subject: "_INBOX.s140.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_millis(50),
            rate_limit: 1_000,
            ..Default::default()
        })
        .await
        .expect("create ackwait rate consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe ackwait rate messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first ackwait timeout")
        .expect("ackwait messages ended")
        .expect("first ackwait error");
    assert_eq!(first.payload.as_ref(), b"a");
    let first_at = tokio::time::Instant::now();
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("ackwait redelivery timeout")
        .expect("ackwait messages ended")
        .expect("ackwait redelivery error");
    let gap = first_at.elapsed();
    assert_eq!(second.payload.as_ref(), b"a");
    assert!(
        gap >= Duration::from_millis(150),
        "rate_limit1000bps ack_wait50ms should pace redelivery beyond ack_wait to >=150ms total, got {gap:?}"
    );
    second.ack().await.expect("ack ackwait redelivery");
    client.flush().await.expect("flush ackwait ack");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_update_settlement_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitupdatesettle",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create settlement stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R11".to_owned()),
            deliver_subject: "_INBOX.s141.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 4_000,
            ..Default::default()
        })
        .await
        .expect("create settlement consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe settlement messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first settlement timeout")
        .expect("settlement messages ended")
        .expect("first settlement error");
    assert_eq!(first.payload.as_ref(), b"a");
    tokio::time::sleep(Duration::from_millis(150)).await;
    let _updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R11".to_owned()),
            deliver_subject: "_INBOX.s141.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 1_000,
            ..Default::default()
        })
        .await
        .expect("lower rate4000 to1000");
    official_publish(&jetstream, "orders.b", b"b").await;
    let published_at = tokio::time::Instant::now();
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second settlement timeout")
        .expect("settlement messages ended")
        .expect("second settlement error");
    let gap = published_at.elapsed();
    assert_eq!(second.payload.as_ref(), b"b");
    assert!(
        gap < Duration::from_millis(100),
        "tokens accrued for150ms at old4000bps should fill70B burst; after lowering to1000bps second should deliver promptly <100ms, got {gap:?}"
    );
    official_publish(&jetstream, "orders.c", b"c").await;
    let _zero: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R11".to_owned()),
            deliver_subject: "_INBOX.s141.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("clear rate limit to zero");
    let cleared_at = tokio::time::Instant::now();
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("third cleared rate timeout")
        .expect("settlement messages ended")
        .expect("third cleared rate error");
    let cleared_gap = cleared_at.elapsed();
    assert_eq!(third.payload.as_ref(), b"c");
    assert!(
        (Duration::from_millis(150)..Duration::from_millis(800)).contains(&cleared_gap),
        "already reserved old-rate wait should survive clearing to zero and release around300-320ms after update, got {cleared_gap:?}"
    );
    first.ack().await.expect("ack settlement first");
    second.ack().await.expect("ack settlement second");
    third.ack().await.expect("ack settlement third");
    client.flush().await.expect("flush settlement acks");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_increase_wait_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitincreasewait",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create increase stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R12".to_owned()),
            deliver_subject: "_INBOX.s142.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 1_000,
            ..Default::default()
        })
        .await
        .expect("create increase consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe increase messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first increase timeout")
        .expect("increase messages ended")
        .expect("first increase error");
    assert_eq!(first.payload.as_ref(), b"a");
    tokio::time::sleep(Duration::from_millis(30)).await;
    official_publish(&jetstream, "orders.b", b"b").await;
    let published_at = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _faster: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R12".to_owned()),
            deliver_subject: "_INBOX.s142.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 8_000,
            ..Default::default()
        })
        .await
        .expect("increase rate1000 to8000");
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second increase timeout")
        .expect("increase messages ended")
        .expect("second increase error");
    let gap = published_at.elapsed();
    assert_eq!(second.payload.as_ref(), b"b");
    assert!(
        gap >= Duration::from_millis(180),
        "already reserved old1000bps wait should keep ~284ms delay despite update8000bps, observed {gap:?}"
    );
    first.ack().await.expect("ack increase first");
    second.ack().await.expect("ack increase second");
    client.flush().await.expect("flush increase acks");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_enable_from_zero_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitenablezero",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create enable stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R13".to_owned()),
            deliver_subject: "_INBOX.s143.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create unthrottled consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe enable messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first enable timeout")
        .expect("enable messages ended")
        .expect("first enable error");
    assert_eq!(first.payload.as_ref(), b"a");
    let _limited: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R13".to_owned()),
            deliver_subject: "_INBOX.s143.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 1_000,
            ..Default::default()
        })
        .await
        .expect("enable rate1000");
    tokio::time::sleep(Duration::from_millis(80)).await;
    official_publish(&jetstream, "orders.b", b"b").await;
    let b_at = tokio::time::Instant::now();
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second enable timeout")
        .expect("enable messages ended")
        .expect("second enable error");
    let b_gap = b_at.elapsed();
    assert_eq!(second.payload.as_ref(), b"b");
    assert!(
        b_gap < Duration::from_millis(100),
        "0→1000bps enable initializes full70B burst, first post-enable message should deliver <100ms, got {b_gap:?}"
    );
    official_publish(&jetstream, "orders.c", b"c").await;
    let c_at = tokio::time::Instant::now();
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("third enable timeout")
        .expect("enable messages ended")
        .expect("third enable error");
    let c_gap = c_at.elapsed();
    assert_eq!(third.payload.as_ref(), b"c");
    assert!(
        c_gap >= Duration::from_millis(180),
        "after consuming burst second post-enable message should be paced >=180ms at1000bps, got {c_gap:?}"
    );
    first.ack().await.expect("ack enable first");
    second.ack().await.expect("ack enable second");
    third.ack().await.expect("ack enable third");
    client.flush().await.expect("flush enable acks");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_burst_shrink_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitburstshrink",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create shrink stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R14".to_owned()),
            deliver_subject: "_INBOX.s144.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 1_000,
            ..Default::default()
        })
        .await
        .expect("create shrink consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe shrink messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first shrink timeout")
        .expect("shrink messages ended")
        .expect("first shrink error");
    assert_eq!(first.payload.as_ref(), b"a");
    tokio::time::sleep(Duration::from_millis(30)).await;
    official_publish(&jetstream, "orders.b", b"b").await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    let mut cfg = stream.info().await.expect("get stream cfg").config.clone();
    cfg.max_message_size = 50;
    jetstream
        .update_stream(cfg)
        .await
        .expect("shrink stream max message size to50");
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second shrink timeout")
        .expect("shrink messages ended")
        .expect("second shrink error");
    assert_eq!(second.payload.as_ref(), b"b");
    let c_at = tokio::time::Instant::now();
    official_publish(&jetstream, "orders.c", b"c").await;
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("third shrink timeout after stream shrink")
        .expect("shrink messages ended")
        .expect("third shrink error");
    let gap = c_at.elapsed();
    assert_eq!(third.payload.as_ref(), b"c");
    assert!(
        gap >= Duration::from_millis(180),
        "existing limiter burst70 should remain after stream max_msg_size shrinks to50; next message must still be allowed (paced>=180ms), got {gap:?}"
    );
    first.ack().await.expect("ack shrink first");
    second.ack().await.expect("ack shrink second");
    third.ack().await.expect("ack shrink third");
    client.flush().await.expect("flush shrink acks");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_update_burst_recompute_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitupdburst",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create burst update stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R15".to_owned()),
            deliver_subject: "_INBOX.s145.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 1_000,
            ..Default::default()
        })
        .await
        .expect("create burst update consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe burst update messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first burst update timeout")
        .expect("burst update messages ended")
        .expect("first burst update error");
    assert_eq!(first.payload.as_ref(), b"a");
    let mut cfg = stream
        .info()
        .await
        .expect("get burst update cfg")
        .config
        .clone();
    cfg.max_message_size = 100;
    jetstream
        .update_stream(cfg)
        .await
        .expect("increase stream max message size to100");
    let _updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R15".to_owned()),
            deliver_subject: "_INBOX.s145.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 2_000,
            ..Default::default()
        })
        .await
        .expect("update rate1000 to2000 recomputes burst");
    let payload = vec![b'x'; 30];
    official_publish(&jetstream, "orders.big", payload.as_slice()).await;
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second burst update timeout: recomputed burst should allow83B message")
        .expect("burst update messages ended")
        .expect("second burst update error");
    assert_eq!(second.payload.as_ref(), payload.as_slice());
    let mut shrunk = stream.info().await.expect("get shrink cfg").config.clone();
    shrunk.max_message_size = 50;
    jetstream
        .update_stream(shrunk)
        .await
        .expect("shrink stream max message size to50");
    let _shrunk_rate: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R15".to_owned()),
            deliver_subject: "_INBOX.s145.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 3_000,
            ..Default::default()
        })
        .await
        .expect("rate2000 to3000 recomputes burst to50");
    official_publish(&jetstream, "orders.oversized", payload.as_slice()).await;
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect(
            "oversized delivery timeout: burst50 with 83B message needs temporary burst support",
        )
        .expect("burst update messages ended")
        .expect("oversized delivery error");
    assert_eq!(third.payload.as_ref(), payload.as_slice());
    first.ack().await.expect("ack burst first");
    second.ack().await.expect("ack burst second");
    third.ack().await.expect("ack oversized third");
    client.flush().await.expect("flush burst acks");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_waiting_burst_change_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitwaitburst",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create waiting burst stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R16".to_owned()),
            deliver_subject: "_INBOX.s146.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 1_000,
            ..Default::default()
        })
        .await
        .expect("create waiting burst consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe waiting burst messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first waiting burst timeout")
        .expect("waiting burst messages ended")
        .expect("first waiting burst error");
    assert_eq!(first.payload.as_ref(), b"a");
    tokio::time::sleep(Duration::from_millis(30)).await;
    official_publish(&jetstream, "orders.b", b"b").await;
    let b_at = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let mut cfg = stream
        .info()
        .await
        .expect("get waiting burst cfg")
        .config
        .clone();
    cfg.max_message_size = 50;
    jetstream
        .update_stream(cfg)
        .await
        .expect("shrink stream max to50 while waiting");
    let _updated: async_nats::jetstream::consumer::PushConsumer = stream
        .update_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R16".to_owned()),
            deliver_subject: "_INBOX.s146.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 2_000,
            ..Default::default()
        })
        .await
        .expect("update rate2000 while reservation waits");
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second waiting burst timeout")
        .expect("waiting burst messages ended")
        .expect("second waiting burst error");
    let b_gap = b_at.elapsed();
    assert_eq!(second.payload.as_ref(), b"b");
    assert!(
        b_gap >= Duration::from_millis(180),
        "existing reservation under1000bps must retain old ~284ms wait despite rate/burst update, got {b_gap:?}"
    );
    let payload = vec![b'x'; 30];
    official_publish(&jetstream, "orders.big", payload.as_slice()).await;
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("third oversized after waiting burst change timeout")
        .expect("waiting burst messages ended")
        .expect("third waiting burst error");
    assert_eq!(third.payload.as_ref(), payload.as_slice());
    first.ack().await.expect("ack waitburst first");
    second.ack().await.expect("ack waitburst second");
    third.ack().await.expect("ack waitburst third");
    client.flush().await.expect("flush waitburst acks");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_nak_during_reservation_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitnakreserved",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create NAK-reserved stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R17".to_owned()),
            deliver_subject: "_INBOX.s147.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 1_000,
            ..Default::default()
        })
        .await
        .expect("create NAK-reserved consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe NAK-reserved messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first NAK-reserved timeout")
        .expect("NAK-reserved messages ended")
        .expect("first NAK-reserved error");
    assert_eq!(first.payload.as_ref(), b"a");
    official_publish(&jetstream, "orders.b", b"b").await;
    let b_published_at = tokio::time::Instant::now();
    // Let the consumer reserve b under its existing 1000 bps debt before a
    // NAK makes a due for redelivery. Upstream already holds b in its
    // dedicated delivery goroutine and delivers b when that reservation
    // expires, ahead of the newly due redelivery of a.
    tokio::time::sleep(Duration::from_millis(30)).await;
    first
        .ack_with(async_nats::jetstream::AckKind::Nak(None))
        .await
        .expect("NAK first rate-reserved message");
    client.flush().await.expect("flush NAK during reservation");
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second NAK-reserved timeout")
        .expect("NAK-reserved messages ended")
        .expect("second NAK-reserved error");
    let second_gap = b_published_at.elapsed();
    assert_eq!(
        second.payload.as_ref(),
        b"b",
        "the already-reserved b must be delivered before a, which became due after the NAK"
    );
    assert!(
        second_gap >= Duration::from_millis(150),
        "b still needs its existing ~320ms rate reservation, got {second_gap:?} from b publish"
    );
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("third NAK-reserved timeout")
        .expect("NAK-reserved messages ended")
        .expect("third NAK-reserved error");
    assert_eq!(
        third.payload.as_ref(),
        b"a",
        "NAKed a is redelivered only after the reserved b delivery completes"
    );
    second.ack().await.expect("ack second NAK-reserved b");
    third.ack().await.expect("ack redelivered a");
    client.flush().await.expect("flush NAK-reserved acks");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_ack_during_reservation_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitackreserved",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create ACK-reserved stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R18".to_owned()),
            deliver_subject: "_INBOX.s148.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 800,
            ..Default::default()
        })
        .await
        .expect("create ACK-reserved consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe ACK-reserved messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first ACK-reserved timeout")
        .expect("ACK-reserved messages ended")
        .expect("first ACK-reserved error");
    assert_eq!(first.payload.as_ref(), b"a");
    official_publish(&jetstream, "orders.b", b"b").await;
    let b_published_at = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(30)).await;
    first
        .ack()
        .await
        .expect("ack first message during b reservation");
    client.flush().await.expect("flush ACK during reservation");
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second ACK-reserved timeout")
        .expect("ACK-reserved messages ended")
        .expect("second ACK-reserved error");
    let second_gap = b_published_at.elapsed();
    assert_eq!(second.payload.as_ref(), b"b");
    assert!(
        second_gap >= Duration::from_millis(250),
        "ACKing a during the reservation must not release reserved b before its scheduled ~400ms wait, got {second_gap:?}"
    );
    second
        .ack()
        .await
        .expect("ack second message after reservation");
    client.flush().await.expect("flush ACK-reserved final ack");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_ack_during_reserved_redelivery_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitackredelivery",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create ACK-reserved-redelivery stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R20".to_owned()),
            deliver_subject: "_INBOX.s150.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 1_000,
            ..Default::default()
        })
        .await
        .expect("create ACK-reserved-redelivery consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe ACK-reserved-redelivery messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first ACK-reserved-redelivery timeout")
        .expect("ACK-reserved-redelivery messages ended")
        .expect("first ACK-reserved-redelivery error");
    assert_eq!(first.payload.as_ref(), b"a");
    first
        .ack_with(async_nats::jetstream::AckKind::Nak(None))
        .await
        .expect("NAK a to reserve its redelivery");
    client
        .flush()
        .await
        .expect("flush NAK for reserved redelivery");
    let redelivery_scheduled_at = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(30)).await;
    // ACK the original dseq1 delivery while the already-selected dseq2
    // redelivery is sleeping on its rate reservation. Upstream removes the
    // pending record here, but the local delivery goroutine still owns the
    // selected pmsg and delivers it when its timer expires; trackPending then
    // re-creates the pending record under the newly assigned consumer seq.
    first
        .ack()
        .await
        .expect("ACK original a during its reserved redelivery wait");
    client
        .flush()
        .await
        .expect("flush ACK during reserved redelivery");
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("reserved redelivery was canceled by ACK instead of keeping its selected pmsg")
        .expect("ACK-reserved-redelivery messages ended")
        .expect("second ACK-reserved-redelivery error");
    let second_gap = redelivery_scheduled_at.elapsed();
    assert_eq!(second.payload.as_ref(), b"a");
    assert!(
        second_gap >= Duration::from_millis(150),
        "the already-selected redelivery must still wait out its old ~320ms rate reservation, got {second_gap:?}"
    );
    second.ack().await.expect("ack the reserved redelivery");
    client
        .flush()
        .await
        .expect("flush reserved-redelivery final ack");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_delete_reserved_redelivery_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitdelreserved",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create delete-reserved stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R21".to_owned()),
            deliver_subject: "_INBOX.s151.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 1_000,
            ..Default::default()
        })
        .await
        .expect("create delete-reserved consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe delete-reserved messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first delete-reserved timeout")
        .expect("delete-reserved messages ended")
        .expect("first delete-reserved error");
    assert_eq!(first.payload.as_ref(), b"a");
    first
        .ack_with(async_nats::jetstream::AckKind::Nak(None))
        .await
        .expect("NAK a to reserve its redelivery");
    client
        .flush()
        .await
        .expect("flush NAK for deleted reservation");
    let redelivery_scheduled_at = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(30)).await;
    // The redelivery has already been selected by the delivery loop and is
    // sleeping on its rate reservation. Deleting the stream's stored copy
    // triggers consumer pending termination, but must not revoke the held
    // pmsg in the sleeping upstream delivery goroutine.
    assert!(
        stream
            .delete_message(1)
            .await
            .expect("official nats.rs delete reserved stream message")
    );
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("deleting the stored message canceled the already-selected reserved redelivery")
        .expect("delete-reserved messages ended")
        .expect("second delete-reserved error");
    let second_gap = redelivery_scheduled_at.elapsed();
    assert_eq!(second.payload.as_ref(), b"a");
    assert!(
        second_gap >= Duration::from_millis(150),
        "the already-selected deleted-message redelivery must still wait out its old ~320ms reservation, got {second_gap:?}"
    );
    second
        .ack()
        .await
        .expect("ack reserved redelivery after delete");
    client
        .flush()
        .await
        .expect("flush deleted-reserved final ack");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rate_limit_delete_reserved_new_message_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitdelnew",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create delete-reserved-new stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R22".to_owned()),
            deliver_subject: "_INBOX.s152.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 1_000,
            ..Default::default()
        })
        .await
        .expect("create delete-reserved-new consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe delete-reserved-new messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first delete-reserved-new timeout")
        .expect("delete-reserved-new messages ended")
        .expect("first delete-reserved-new error");
    assert_eq!(first.payload.as_ref(), b"a");
    official_publish(&jetstream, "orders.b", b"b").await;
    let b_published_at = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(30)).await;
    // b is the new delivery selected under the rate reservation. Its stored
    // stream copy is deleted while the delivery goroutine sleeps with b's
    // pmsg; the selected delivery must still wake at its old reservation.
    assert!(
        stream
            .delete_message(2)
            .await
            .expect("official nats.rs delete reserved new stream message")
    );
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("deleting the stored copy canceled the already-selected new reservation")
        .expect("delete-reserved-new messages ended")
        .expect("second delete-reserved-new error");
    let second_gap = b_published_at.elapsed();
    assert_eq!(second.payload.as_ref(), b"b");
    assert!(
        second_gap >= Duration::from_millis(150),
        "the already-selected deleted new message must still wait out its old ~320ms reservation, got {second_gap:?}"
    );
    second.ack().await.expect("ack reserved new b after delete");
    first
        .ack()
        .await
        .expect("ack original a after reserved new b");
    client
        .flush()
        .await
        .expect("flush delete-reserved-new acks");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_stream_purge_clears_pending_consumer_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialstreampurgepending",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create purge-pending stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R23".to_owned()),
            deliver_subject: "_INBOX.s153.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create purge-pending consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe purge-pending messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first purge-pending timeout")
        .expect("purge-pending messages ended")
        .expect("first purge-pending error");
    assert_eq!(first.payload.as_ref(), b"a");
    let _purge = stream
        .purge()
        .await
        .expect("official nats.rs purge stream with pending consumer");
    tokio::time::sleep(Duration::from_millis(60)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_filtered_stream_purge_pending_consumer_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialfilteredpurge",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create filtered-purge stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    official_publish(&jetstream, "orders.b", b"b").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R24".to_owned()),
            deliver_subject: "_INBOX.s154.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create filtered-purge consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe filtered-purge messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first filtered-purge timeout")
        .expect("filtered-purge messages ended")
        .expect("first filtered-purge error");
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second filtered-purge timeout")
        .expect("filtered-purge messages ended")
        .expect("second filtered-purge error");
    assert_eq!(first.payload.as_ref(), b"a");
    assert_eq!(second.payload.as_ref(), b"b");
    let _purge = stream
        .purge()
        .filter("orders.a")
        .await
        .expect("official nats.rs filtered purge orders.a");
    tokio::time::sleep(Duration::from_millis(60)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    let _ = (first, second);
    vec![value]
}

async fn run_official_filter_exact_purge_pending_consumer_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialfilteredpurgeexact",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create exact-filter purge stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    official_publish(&jetstream, "orders.b", b"b").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R25".to_owned()),
            deliver_subject: "_INBOX.s155.delivery".to_owned(),
            filter_subject: "orders.a".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create exact-filter purge consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe exact-filter purge messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first exact-filter purge timeout")
        .expect("exact-filter purge messages ended")
        .expect("first exact-filter purge error");
    assert_eq!(first.payload.as_ref(), b"a");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _purge = stream
        .purge()
        .filter("orders.a")
        .await
        .expect("official nats.rs exact filtered purge orders.a");
    tokio::time::sleep(Duration::from_millis(60)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    let _ = first;
    vec![value]
}

async fn run_official_max_msgs_eviction_terminates_pending_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialmaxmsgsevict",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_messages: 1,
            ..Default::default()
        })
        .await
        .expect("create max_msgs eviction stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R26".to_owned()),
            deliver_subject: "_INBOX.s156.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create max_msgs eviction consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe max_msgs eviction messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first max_msgs eviction timeout")
        .expect("max_msgs eviction messages ended")
        .expect("first max_msgs eviction error");
    assert_eq!(first.payload.as_ref(), b"a");
    official_publish(&jetstream, "orders.b", b"b").await;
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second max_msgs eviction timeout")
        .expect("max_msgs eviction messages ended")
        .expect("second max_msgs eviction error");
    assert_eq!(second.payload.as_ref(), b"b");
    second.ack().await.expect("ack surviving b");
    client.flush().await.expect("flush surviving b ack");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    let _ = first;
    vec![value]
}

async fn run_official_max_bytes_eviction_terminates_pending_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialmaxbytesevict",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_bytes: 25,
            ..Default::default()
        })
        .await
        .expect("create max_bytes eviction stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R27".to_owned()),
            deliver_subject: "_INBOX.s157.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create max_bytes eviction consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe max_bytes eviction messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first max_bytes eviction timeout")
        .expect("max_bytes eviction messages ended")
        .expect("first max_bytes eviction error");
    assert_eq!(first.payload.as_ref(), b"a");
    official_publish(&jetstream, "orders.b", b"b").await;
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second max_bytes eviction timeout")
        .expect("max_bytes eviction messages ended")
        .expect("second max_bytes eviction error");
    assert_eq!(second.payload.as_ref(), b"b");
    second.ack().await.expect("ack surviving max_bytes b");
    client.flush().await.expect("flush max_bytes surviving ack");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    let _ = first;
    vec![value]
}

async fn run_official_ttl_expiry_terminates_pending_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialttlevictpending",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_age: Duration::from_millis(500),
            ..Default::default()
        })
        .await
        .expect("create TTL eviction stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R28".to_owned()),
            deliver_subject: "_INBOX.s158.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create TTL eviction consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe TTL eviction messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first TTL eviction timeout")
        .expect("TTL eviction messages ended")
        .expect("first TTL eviction error");
    assert_eq!(first.payload.as_ref(), b"a");
    tokio::time::sleep(Duration::from_millis(850)).await;
    let _refreshed = jetstream
        .get_stream("ORDERS")
        .await
        .expect("official nats.rs refresh TTL stream info");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    let _ = first;
    vec![value]
}

async fn run_official_typed_account_info_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialtypedaccountinfo",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_bytes: 25,
            ..Default::default()
        })
        .await
        .expect("create typed account info stream");
    let account = jetstream
        .query_account()
        .await
        .expect("official async-nats typed query_account must parse ACCOUNT.INFO");
    vec![json!({
        "memory": account.memory,
        "storage": account.storage,
        "reserved_memory": account.reserved_memory,
        "reserved_storage": account.reserved_storage,
        "streams": account.streams,
        "consumers": account.consumers,
        "requests_total": account.requests.total,
        "requests_errors": account.requests.errors,
        "limits_max_memory": account.limits.max_memory,
        "limits_max_storage": account.limits.max_storage,
        "limits_max_streams": account.limits.max_streams,
        "limits_max_consumers": account.limits.max_consumers,
        "limits_max_ack_pending": account.limits.max_ack_pending,
        "limits_max_bytes_required": account.limits.max_bytes_required,
    })]
}

async fn run_official_max_msgs_per_subject_eviction_terminates_pending_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialmaxpersubjevict",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_messages_per_subject: 1,
            ..Default::default()
        })
        .await
        .expect("create max_msgs_per_subject eviction stream");
    official_publish(&jetstream, "orders.a", b"a1").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R29".to_owned()),
            deliver_subject: "_INBOX.s160.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create max_msgs_per_subject eviction consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe max_msgs_per_subject eviction messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first max_msgs_per_subject eviction timeout")
        .expect("max_msgs_per_subject eviction messages ended")
        .expect("first max_msgs_per_subject eviction error");
    assert_eq!(first.payload.as_ref(), b"a1");
    official_publish(&jetstream, "orders.a", b"a2").await;
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second max_msgs_per_subject eviction timeout")
        .expect("max_msgs_per_subject eviction messages ended")
        .expect("second max_msgs_per_subject eviction error");
    assert_eq!(second.payload.as_ref(), b"a2");
    second.ack().await.expect("ack surviving a2");
    client.flush().await.expect("flush surviving a2 ack");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    let _ = first;
    vec![value]
}

async fn run_official_rollup_terminates_pending_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialrolluppending",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_rollup: true,
            ..Default::default()
        })
        .await
        .expect("create rollup pending stream");
    official_publish(&jetstream, "orders.a", b"old1").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R30".to_owned()),
            deliver_subject: "_INBOX.s161.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create rollup pending consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe rollup pending messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first rollup pending timeout")
        .expect("rollup pending messages ended")
        .expect("first rollup pending error");
    assert_eq!(first.payload.as_ref(), b"old1");
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Rollup", "sub");
    jetstream
        .publish_with_headers("orders.a", headers, b"rolled".to_vec().into())
        .await
        .expect("official nats.rs rollup publish request")
        .await
        .expect("official nats.rs rollup publish ack");
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second rollup pending timeout")
        .expect("rollup pending messages ended")
        .expect("second rollup pending error");
    assert_eq!(second.payload.as_ref(), b"rolled");
    second.ack().await.expect("ack surviving rolled message");
    client.flush().await.expect("flush rolled message ack");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    let _ = first;
    vec![value]
}

async fn run_official_filtered_purge_interior_pending_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialfilteredinterior",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create interior filtered purge stream");
    for (subject, payload) in [
        ("orders.a", b"a1".as_slice()),
        ("orders.b", b"b1"),
        ("orders.a", b"a2"),
        ("orders.b", b"b2"),
    ] {
        official_publish(&jetstream, subject, payload).await;
    }
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R31".to_owned()),
            deliver_subject: "_INBOX.s162.delivery".to_owned(),
            filter_subject: "orders.*".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create interior filtered purge consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe interior filtered purge messages");
    wait_push_bound(monitor_port);
    for expected in [&b"a1"[..], b"b1", b"a2", b"b2"] {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("interior filtered purge delivery timeout")
            .expect("interior filtered purge messages ended")
            .expect("interior filtered purge delivery error");
        assert_eq!(message.payload.as_ref(), expected);
    }
    let _purge = stream
        .purge()
        .filter("orders.a")
        .await
        .expect("official nats.rs interior filtered purge orders.a");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rollup_all_terminates_all_pending_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialrollupallpending",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_rollup: true,
            ..Default::default()
        })
        .await
        .expect("create rollup-all pending stream");
    official_publish(&jetstream, "orders.a", b"olda").await;
    official_publish(&jetstream, "orders.b", b"oldb").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R32".to_owned()),
            deliver_subject: "_INBOX.s163.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create rollup-all pending consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe rollup-all pending messages");
    wait_push_bound(monitor_port);
    for expected in [&b"olda"[..], b"oldb"] {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("rollup-all old delivery timeout")
            .expect("rollup-all messages ended")
            .expect("rollup-all old delivery error");
        assert_eq!(message.payload.as_ref(), expected);
    }
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Rollup", "all");
    jetstream
        .publish_with_headers("orders.c", headers, b"allnew".to_vec().into())
        .await
        .expect("official nats.rs rollup-all publish request")
        .await
        .expect("official nats.rs rollup-all publish ack");
    let new_message = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("rollup-all new delivery timeout")
        .expect("rollup-all messages ended")
        .expect("rollup-all new delivery error");
    assert_eq!(new_message.payload.as_ref(), b"allnew");
    new_message.ack().await.expect("ack rollup-all survivor");
    client.flush().await.expect("flush rollup-all ack");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_invalid_rollup_rejected_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialinvalidrollup",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_rollup: true,
            ..Default::default()
        })
        .await
        .expect("create invalid rollup stream");
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Rollup", "bogus");
    let rejection = match jetstream
        .publish_with_headers("orders.a", headers, b"bad".to_vec().into())
        .await
        .expect("official nats.rs invalid rollup publish request")
        .await
    {
        Ok(ack) => format!("unexpected-ok: {ack:?}"),
        Err(error) => format!("error: {error:?}"),
    };
    official_publish(&jetstream, "orders.a", b"ok").await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![json!({"rejection": rejection, "jsz": value})]
}

async fn run_official_rollup_not_permitted_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialrollupnotpermitted",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create rollup-disallowed stream");
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Rollup", "sub");
    let rejection = match jetstream
        .publish_with_headers("orders.a", headers, b"bad".to_vec().into())
        .await
        .expect("official nats.rs disallowed rollup publish request")
        .await
    {
        Ok(ack) => format!("unexpected-ok: {ack:?}"),
        Err(error) => format!("error: {error:?}"),
    };
    official_publish(&jetstream, "orders.a", b"ok").await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![json!({"rejection": rejection, "jsz": value})]
}

async fn run_official_rollup_requires_purge_permission_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialrolluprequirespurge",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let rejection = match jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_rollup: true,
            deny_purge: true,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut valid = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "VALID".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_rollup: true,
            ..Default::default()
        })
        .await
        .expect("valid rollup stream creation after rejected invalid config");
    let valid_info = valid
        .info()
        .await
        .expect("valid rollup stream info after creation");
    vec![json!({
        "rejection": rejection,
        "valid_stream": valid_info.config.name,
        "allow_rollup": valid_info.config.allow_rollup,
        "deny_purge": valid_info.config.deny_purge,
        "storage": valid_info.config.storage,
    })]
}

async fn run_official_stream_update_rollup_deny_purge_conflict_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialupdaterollupconflict",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_rollup: true,
            deny_purge: false,
            ..Default::default()
        })
        .await
        .expect("create valid rollup stream for update conflict test");
    let rejection = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_rollup: true,
            deny_purge: true,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut stream_after = jetstream
        .get_stream("ORDERS")
        .await
        .expect("stream info after rejected conflicting update");
    let after = stream_after
        .info()
        .await
        .expect("typed stream info after rejected conflicting update");
    vec![json!({
        "rejection": rejection,
        "allow_rollup": after.config.allow_rollup,
        "deny_purge": after.config.deny_purge,
        "storage": after.config.storage,
    })]
}

async fn run_official_purge_keep_latest_pending_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpurgekeeplatest",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create purge keep-latest stream");
    for (subject, payload) in [
        ("orders.a", b"a1".as_slice()),
        ("orders.b", b"b1"),
        ("orders.c", b"c1"),
    ] {
        official_publish(&jetstream, subject, payload).await;
    }
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R33".to_owned()),
            deliver_subject: "_INBOX.s168.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create purge keep-latest consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe purge keep-latest messages");
    wait_push_bound(monitor_port);
    for expected in [&b"a1"[..], b"b1", b"c1"] {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("purge keep-latest delivery timeout")
            .expect("purge keep-latest messages ended")
            .expect("purge keep-latest delivery error");
        assert_eq!(message.payload.as_ref(), expected);
    }
    let _purge = stream
        .purge()
        .keep(1)
        .await
        .expect("official nats.rs purge keep1");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_purge_sequence_past_end_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpurgesequencepastend",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create purge sequence past end stream");
    for (subject, payload) in [
        ("orders.a", b"a1".as_slice()),
        ("orders.b", b"b1"),
        ("orders.c", b"c1"),
    ] {
        official_publish(&jetstream, subject, payload).await;
    }
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R34".to_owned()),
            deliver_subject: "_INBOX.s169.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create purge sequence past end consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe purge sequence past end messages");
    wait_push_bound(monitor_port);
    for expected in [&b"a1"[..], b"b1", b"c1"] {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("purge sequence past end delivery timeout")
            .expect("purge sequence past end messages ended")
            .expect("purge sequence past end delivery error");
        assert_eq!(message.payload.as_ref(), expected);
    }
    let _purge = stream
        .purge()
        .sequence(10)
        .await
        .expect("official nats.rs purge sequence10 past last3");
    tokio::time::sleep(Duration::from_millis(60)).await;
    official_publish(&jetstream, "orders.d", b"d1").await;
    let after_message = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("purge sequence past end post-purge delivery timeout")
        .expect("purge sequence past end messages ended")
        .expect("purge sequence past end post-purge delivery error");
    assert_eq!(after_message.payload.as_ref(), b"d1");
    assert_eq!(
        after_message
            .info()
            .expect("post-purge d1 delivery info")
            .stream_sequence,
        10
    );
    after_message.ack().await.expect("ack post-purge d1");
    client.flush().await.expect("flush post-purge d1 ack");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_discard_new_per_subject_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialdiscardnewpersubject",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_messages_per_subject: 1,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            discard_new_per_subject: true,
            ..Default::default()
        })
        .await
        .expect("create discard_new_per_subject stream");
    official_publish(&jetstream, "orders.a", b"a1").await;
    let rejection = match jetstream
        .publish("orders.a".to_owned(), b"a2".to_vec().into())
        .await
        .expect("official nats.rs per-subject discard publish request")
        .await
    {
        Ok(ack) => format!("unexpected-ok: {ack:?}"),
        Err(error) => format!("error: {error:?}"),
    };
    official_publish(&jetstream, "orders.b", b"b1").await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![json!({"rejection": rejection, "jsz": value})]
}

async fn run_official_rollup_does_not_bypass_discard_new_max_msgs_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialrollupdiscardnewmaxmsgs",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_messages: 1,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            allow_rollup: true,
            ..Default::default()
        })
        .await
        .expect("create global max_msgs discard-new rollup stream");
    official_publish(&jetstream, "orders.a", b"old1").await;
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Rollup", "sub");
    let rejection = match jetstream
        .publish_with_headers("orders.a", headers, b"rolled".to_vec().into())
        .await
        .expect("official nats.rs rollup under global max_msgs publish request")
        .await
    {
        Ok(ack) => format!("unexpected-ok: {ack:?}"),
        Err(error) => format!("error: {error:?}"),
    };
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![json!({"rejection": rejection, "jsz": value})]
}

async fn run_official_rollup_allowed_when_discard_new_per_subject_full_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialrollupreplacesdiscardnewsubject",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_messages_per_subject: 1,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            discard_new_per_subject: true,
            allow_rollup: true,
            ..Default::default()
        })
        .await
        .expect("create full per-subject discard-new rollup stream");
    official_publish(&jetstream, "orders.a", b"old1").await;
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Rollup", "sub");
    let ack = jetstream
        .publish_with_headers("orders.a", headers, b"rolled".to_vec().into())
        .await
        .expect("official nats.rs rollup replace under full per-subject limit request")
        .await
        .expect("rollup sub should replace full same-subject discard-new message");
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![json!({"ack_sequence": ack.sequence, "jsz": value})]
}

async fn run_official_max_bytes_discard_new_subject_replacement_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialmaxbytesdiscardnewreplace",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_messages_per_subject: 1,
            max_bytes: 40,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            ..Default::default()
        })
        .await
        .expect("create max_bytes discard-new per-subject replacement stream");
    official_publish(&jetstream, "orders.a", b"aaaa").await;
    let replacement = match jetstream
        .publish("orders.a".to_owned(), b"bbbb".to_vec().into())
        .await
        .expect("official nats.rs equal-size replacement request")
        .await
    {
        Ok(ack) => format!("ok: {ack:?}"),
        Err(error) => format!("error: {error:?}"),
    };
    let oversized = match jetstream
        .publish(
            "orders.a".to_owned(),
            b"cccccccccccccccccccc".to_vec().into(),
        )
        .await
        .expect("official nats.rs oversized replacement request")
        .await
    {
        Ok(ack) => format!("unexpected-ok: {ack:?}"),
        Err(error) => format!("error: {error:?}"),
    };
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![json!({
        "replacement": replacement,
        "oversized": oversized,
        "jsz": value,
    })]
}

async fn run_official_max_bytes_discard_new_replacement_terminates_pending_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialmaxbytesreplacepending",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_messages_per_subject: 1,
            max_bytes: 40,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            ..Default::default()
        })
        .await
        .expect("create max_bytes replacement pending stream");
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R35".to_owned()),
            deliver_subject: "_INBOX.s174.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create max_bytes replacement pending consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe max_bytes replacement pending messages");
    wait_push_bound(monitor_port);
    official_publish(&jetstream, "orders.a", b"aaaa").await;
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("max_bytes replacement first delivery timeout")
        .expect("max_bytes replacement messages ended")
        .expect("max_bytes replacement first delivery error");
    assert_eq!(first.payload.as_ref(), b"aaaa");
    official_publish(&jetstream, "orders.a", b"bbbb").await;
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("max_bytes replacement second delivery timeout")
        .expect("max_bytes replacement messages ended")
        .expect("max_bytes replacement second delivery error");
    assert_eq!(second.payload.as_ref(), b"bbbb");
    let info = second.info().expect("max_bytes replacement second info");
    assert_eq!(info.consumer_sequence, 2);
    assert_eq!(info.stream_sequence, 2);
    second
        .ack()
        .await
        .expect("ack max_bytes replacement second");
    client
        .flush()
        .await
        .expect("flush max_bytes replacement ack");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_rollup_replaces_at_full_bytes_discard_new_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialrollupatfullbytesdiscardnew",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_messages_per_subject: 1,
            max_bytes: 80,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            allow_rollup: true,
            ..Default::default()
        })
        .await
        .expect("create full-bytes discard-new rollup replacement stream");
    let old_payload = vec![b'a'; 36];
    official_publish(&jetstream, "orders.a", &old_payload).await;
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Rollup", "sub");
    let ack = jetstream
        .publish_with_headers("orders.a", headers, b"rolled".to_vec().into())
        .await
        .expect("official nats.rs full-bytes rollup replacement request")
        .await
        .expect("equal-record-size rollup sub should replace when max_bytes would be exceeded");
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![json!({"ack_sequence": ack.sequence, "jsz": value})]
}

async fn run_official_larger_rollup_rejected_at_full_bytes_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officiallargerrolluprejectedbytes",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_messages_per_subject: 1,
            max_bytes: 40,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            allow_rollup: true,
            ..Default::default()
        })
        .await
        .expect("create full-bytes discard-new stream for larger rollup rejection");
    official_publish(&jetstream, "orders.a", b"old1").await;
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Rollup", "sub");
    let rejection = match jetstream
        .publish_with_headers("orders.a", headers, b"rolled".to_vec().into())
        .await
        .expect("official nats.rs larger rollup under max_bytes request")
        .await
    {
        Ok(ack) => format!("unexpected-ok: {ack:?}"),
        Err(error) => format!("error: {error:?}"),
    };
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![json!({"rejection": rejection, "jsz": value})]
}

async fn run_official_filtered_sequence_purge_pending_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialfilteredsequencepurge",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create filtered sequence purge stream");
    for (subject, payload) in [
        ("orders.a", b"a1".as_slice()),
        ("orders.b", b"b1"),
        ("orders.a", b"a2"),
        ("orders.b", b"b2"),
    ] {
        official_publish(&jetstream, subject, payload).await;
    }
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R36".to_owned()),
            deliver_subject: "_INBOX.s177.delivery".to_owned(),
            filter_subject: "orders.*".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create filtered sequence purge consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe filtered sequence purge messages");
    wait_push_bound(monitor_port);
    for expected in [&b"a1"[..], b"b1", b"a2", b"b2"] {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("filtered sequence purge delivery timeout")
            .expect("filtered sequence purge messages ended")
            .expect("filtered sequence purge delivery error");
        assert_eq!(message.payload.as_ref(), expected);
    }
    let purge = stream
        .purge()
        .filter("orders.a")
        .sequence(3)
        .await
        .expect("official nats.rs filtered sequence3 purge orders.a");
    assert_eq!(purge.purged, 1);
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_wildcard_filtered_purge_preserves_nonmatching_pending_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialwildcardfilteredpurge",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned(), "events.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create wildcard filtered purge stream");
    for (subject, payload) in [
        ("orders.a", b"a1".as_slice()),
        ("events.x", b"x1"),
        ("orders.b", b"b1"),
    ] {
        official_publish(&jetstream, subject, payload).await;
    }
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R37".to_owned()),
            deliver_subject: "_INBOX.s178.delivery".to_owned(),
            filter_subject: ">".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create wildcard filtered purge consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe wildcard filtered purge messages");
    wait_push_bound(monitor_port);
    for expected in [&b"a1"[..], b"x1", b"b1"] {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("wildcard filtered purge delivery timeout")
            .expect("wildcard filtered purge messages ended")
            .expect("wildcard filtered purge delivery error");
        assert_eq!(message.payload.as_ref(), expected);
    }
    let purge = stream
        .purge()
        .filter("orders.*")
        .await
        .expect("official nats.rs wildcard filtered purge orders.*");
    assert_eq!(purge.purged, 2);
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_multi_filter_consumer_wildcard_purge_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialmultifilterwildcardpurge",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned(), "events.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create multi-filter wildcard purge stream");
    for (subject, payload) in [
        ("orders.a", b"a1".as_slice()),
        ("orders.b", b"b1"),
        ("orders.c", b"c1"),
        ("events.x", b"x1"),
    ] {
        official_publish(&jetstream, subject, payload).await;
    }
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R38".to_owned()),
            deliver_subject: "_INBOX.s179.delivery".to_owned(),
            filter_subjects: vec!["orders.a".to_owned(), "orders.b".to_owned()],
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create multi-filter wildcard purge consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe multi-filter wildcard purge messages");
    wait_push_bound(monitor_port);
    for expected in [&b"a1"[..], b"b1"] {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("multi-filter wildcard purge delivery timeout")
            .expect("multi-filter wildcard purge messages ended")
            .expect("multi-filter wildcard purge delivery error");
        assert_eq!(message.payload.as_ref(), expected);
    }
    let purge = stream
        .purge()
        .filter("orders.*")
        .await
        .expect("official nats.rs wildcard purge with multi-filter consumer");
    assert_eq!(purge.purged, 3);
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_multi_filter_partial_overlap_wider_purge_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialmultifilterwiderpurge",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned(), "events.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create multi-filter partial-overlap purge stream");
    for (subject, payload) in [
        ("orders.a", b"a1".as_slice()),
        ("orders.b", b"b1"),
        ("orders.c", b"c1"),
        ("events.x", b"x1"),
        ("events.y", b"y1"),
    ] {
        official_publish(&jetstream, subject, payload).await;
    }
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R39".to_owned()),
            deliver_subject: "_INBOX.s180.delivery".to_owned(),
            filter_subjects: vec!["orders.a".to_owned(), "events.*".to_owned()],
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create multi-filter partial-overlap purge consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe multi-filter partial-overlap purge messages");
    wait_push_bound(monitor_port);
    for expected in [&b"a1"[..], b"x1", b"y1"] {
        let message = tokio::time::timeout(Duration::from_secs(2), messages.next())
            .await
            .expect("multi-filter partial-overlap purge delivery timeout")
            .expect("multi-filter partial-overlap purge messages ended")
            .expect("multi-filter partial-overlap purge delivery error");
        assert_eq!(message.payload.as_ref(), expected);
    }
    let purge =
        stream.purge().filter("orders.*").await.expect(
            "official nats.rs wildcard purge with partially overlapping multi-filter consumer",
        );
    assert_eq!(purge.purged, 3);
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_discard_new_global_max_allows_per_subject_replacement_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialdiscardnewglobalreplace",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let _stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_messages: 1,
            max_messages_per_subject: 1,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            ..Default::default()
        })
        .await
        .expect("create global discard-new full per-subject replacement stream");
    official_publish(&jetstream, "orders.a", b"a1").await;
    let replacement = match jetstream
        .publish("orders.a".to_owned(), b"a2".to_vec().into())
        .await
        .expect("official nats.rs global discard-new same-subject replacement request")
        .await
    {
        Ok(ack) => format!("ok: {ack:?}"),
        Err(error) => format!("error: {error:?}"),
    };
    let other_subject = match jetstream
        .publish("orders.b".to_owned(), b"b1".to_vec().into())
        .await
        .expect("official nats.rs global discard-new other-subject request")
        .await
    {
        Ok(ack) => format!("unexpected-ok: {ack:?}"),
        Err(error) => format!("error: {error:?}"),
    };
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![json!({
        "replacement": replacement,
        "other_subject": other_subject,
        "jsz": value,
    })]
}

async fn run_official_discard_new_global_max_subject_replacement_terminates_pending_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialdiscardnewglobalreplacepending",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_messages: 1,
            max_messages_per_subject: 1,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            ..Default::default()
        })
        .await
        .expect("create global discard-new replacement pending stream");
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R40".to_owned()),
            deliver_subject: "_INBOX.s182.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("create global discard-new replacement pending consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe global discard-new replacement pending messages");
    wait_push_bound(monitor_port);
    official_publish(&jetstream, "orders.a", b"a1").await;
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("global discard-new replacement first timeout")
        .expect("global discard-new replacement messages ended")
        .expect("global discard-new replacement first error");
    assert_eq!(first.payload.as_ref(), b"a1");
    official_publish(&jetstream, "orders.a", b"a2").await;
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("global discard-new replacement second timeout")
        .expect("global discard-new replacement messages ended")
        .expect("global discard-new replacement second error");
    assert_eq!(second.payload.as_ref(), b"a2");
    let info = second.info().expect("global discard-new replacement info");
    assert_eq!(info.consumer_sequence, 2);
    assert_eq!(info.stream_sequence, 2);
    second
        .ack()
        .await
        .expect("ack global discard-new replacement");
    client
        .flush()
        .await
        .expect("flush global discard-new replacement ack");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_deny_purge_rejected_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialdenypurgerejected",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            deny_purge: true,
            ..Default::default()
        })
        .await
        .expect("create deny_purge stream");
    official_publish(&jetstream, "orders.a", b"a1").await;
    let rejection = match stream.purge().await {
        Ok(response) => format!("unexpected-ok: {response:?}"),
        Err(error) => format!("error: {error:?}"),
    };
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![json!({"rejection": rejection, "jsz": value})]
}

async fn run_official_deny_delete_rejected_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialdenydeleterejected",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            deny_delete: true,
            ..Default::default()
        })
        .await
        .expect("create deny_delete stream");
    official_publish(&jetstream, "orders.a", b"a1").await;
    let rejection = match stream.delete_message(1).await {
        Ok(value) => format!("unexpected-ok: {value:?}"),
        Err(error) => format!("error: {error:?}"),
    };
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![json!({"rejection": rejection, "jsz": value})]
}

async fn run_official_sealed_purge_rejected_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialsealedpurgerejected",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let sealed_create = match jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            sealed: true,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            sealed: false,
            ..Default::default()
        })
        .await
        .expect("create unsealed stream before update");
    jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            sealed: true,
            ..Default::default()
        })
        .await
        .expect("seal existing stream by update");
    let rejection = match stream.purge().await {
        Ok(response) => format!("unexpected-ok: {response:?}"),
        Err(error) => format!("error: {error:?}"),
    };
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![json!({
        "sealed_create": sealed_create,
        "rejection": rejection,
        "jsz": value,
    })]
}

async fn run_official_sealed_delete_rejected_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialsealeddeleterejected",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create unsealed stream before sealing for delete");
    official_publish(&jetstream, "orders.a", b"a1").await;
    jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            sealed: true,
            ..Default::default()
        })
        .await
        .expect("seal existing stream with message by update");
    let rejection = match stream.delete_message(1).await {
        Ok(value) => format!("unexpected-ok: {value:?}"),
        Err(error) => format!("error: {error:?}"),
    };
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![json!({"rejection": rejection, "jsz": value})]
}

async fn run_official_sealed_update_cannot_unseal_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialsealedcannotunseal",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create unsealed stream before unseal test");
    let sealed_info = jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            sealed: true,
            ..Default::default()
        })
        .await
        .expect("seal stream by update");
    assert!(sealed_info.config.sealed);
    let rejection = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            sealed: false,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut after_stream = jetstream
        .get_stream("ORDERS")
        .await
        .expect("get sealed stream after attempted unseal");
    let after = after_stream
        .info()
        .await
        .expect("typed sealed stream info after attempted unseal");
    vec![json!({
        "rejection": rejection,
        "sealed_after": after.config.sealed,
        "deny_delete_after": after.config.deny_delete,
        "deny_purge_after": after.config.deny_purge,
        "allow_rollup_after": after.config.allow_rollup,
        "discard_after": format!("{:?}", after.config.discard),
        "max_age_after_ms": after.config.max_age.as_millis(),
    })]
}

async fn run_official_update_cannot_cancel_deny_flags_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialupdatecannotcanceldeny",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            deny_delete: true,
            deny_purge: true,
            ..Default::default()
        })
        .await
        .expect("create stream with both deny flags");
    let cancel_delete = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            deny_delete: false,
            deny_purge: true,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let cancel_purge = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            deny_delete: true,
            deny_purge: false,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut after_stream = jetstream
        .get_stream("ORDERS")
        .await
        .expect("get stream after denied cancel updates");
    let after = after_stream
        .info()
        .await
        .expect("typed stream info after denied cancel updates");
    vec![json!({
        "cancel_delete": cancel_delete,
        "cancel_purge": cancel_purge,
        "deny_delete_after": after.config.deny_delete,
        "deny_purge_after": after.config.deny_purge,
    })]
}

async fn run_official_update_cannot_change_storage_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialupdatecannotchangestorage",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create memory stream before storage change test");
    let rejection = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::File,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut after_stream = jetstream
        .get_stream("ORDERS")
        .await
        .expect("get stream after attempted storage change");
    let after = after_stream
        .info()
        .await
        .expect("typed stream info after attempted storage change");
    let storage_after = format!("{:?}", after.config.storage);
    vec![json!({"rejection": rejection, "storage_after": storage_after})]
}

async fn run_official_update_cannot_change_retention_to_workqueue_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialupdatecannotchangeworkqueue",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            retention: async_nats::jetstream::stream::RetentionPolicy::Limits,
            ..Default::default()
        })
        .await
        .expect("create limits-retention stream before workqueue update test");
    let rejection = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            retention: async_nats::jetstream::stream::RetentionPolicy::WorkQueue,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut after_stream = jetstream
        .get_stream("ORDERS")
        .await
        .expect("get stream after attempted retention change");
    let after = after_stream
        .info()
        .await
        .expect("typed stream info after attempted retention change");
    let retention_after = format!("{:?}", after.config.retention);
    vec![json!({"rejection": rejection, "retention_after": retention_after})]
}

async fn run_official_update_discard_new_per_subject_requires_discard_new_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialupdatediscardnewrequiresnew",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            discard: async_nats::jetstream::stream::DiscardPolicy::Old,
            max_messages_per_subject: -1,
            discard_new_per_subject: false,
            ..Default::default()
        })
        .await
        .expect("create limits/discard old stream before invalid per-subject update");
    let rejection = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            discard: async_nats::jetstream::stream::DiscardPolicy::Old,
            max_messages_per_subject: -1,
            discard_new_per_subject: true,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut after_stream = jetstream
        .get_stream("ORDERS")
        .await
        .expect("get stream after invalid per-subject update");
    let after = after_stream
        .info()
        .await
        .expect("typed stream info after invalid per-subject update");
    let discard_after = format!("{:?}", after.config.discard);
    vec![json!({
        "rejection": rejection,
        "discard_after": discard_after,
        "discard_new_per_subject_after": after.config.discard_new_per_subject,
        "max_messages_per_subject_after": after.config.max_messages_per_subject,
    })]
}

async fn run_official_create_discard_new_per_subject_requires_discard_new_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialcreatediscardnewrequiresnew",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let invalid_create = match jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            discard: async_nats::jetstream::stream::DiscardPolicy::Old,
            max_messages_per_subject: -1,
            discard_new_per_subject: true,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut valid_stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            max_messages_per_subject: 1,
            discard_new_per_subject: true,
            ..Default::default()
        })
        .await
        .expect("create valid discard-new per-subject stream after invalid create");
    let info = valid_stream.info().await.expect("valid typed stream info");
    let discard_after = format!("{:?}", info.config.discard);
    vec![json!({
        "invalid_create": invalid_create,
        "valid_created": true,
        "discard_after": discard_after,
        "discard_new_per_subject_after": info.config.discard_new_per_subject,
        "max_messages_per_subject_after": info.config.max_messages_per_subject,
    })]
}

async fn run_official_update_discard_new_per_subject_requires_positive_max_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialupdatediscardnewrequirespositive",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            discard: async_nats::jetstream::stream::DiscardPolicy::Old,
            max_messages_per_subject: -1,
            discard_new_per_subject: false,
            ..Default::default()
        })
        .await
        .expect("create limits/discard old stream before nonpositive per-subject max update");
    let rejection = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            max_messages_per_subject: -1,
            discard_new_per_subject: true,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut after_stream = jetstream
        .get_stream("ORDERS")
        .await
        .expect("get stream after nonpositive per-subject max update");
    let after = after_stream
        .info()
        .await
        .expect("typed stream info after nonpositive per-subject max update");
    let discard_after = format!("{:?}", after.config.discard);
    vec![json!({
        "rejection": rejection,
        "discard_after": discard_after,
        "discard_new_per_subject_after": after.config.discard_new_per_subject,
        "max_messages_per_subject_after": after.config.max_messages_per_subject,
    })]
}

async fn run_official_update_cannot_disable_allow_msg_ttl_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialupdatecannotdisablettl",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let created = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_ttl: true,
            ..Default::default()
        })
        .await
        .expect("create stream with allow_message_ttl=true");
    let mut created = created;
    assert!(
        created
            .info()
            .await
            .expect("typed info after allow_message_ttl=true create")
            .config
            .allow_message_ttl
    );
    let rejection = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_ttl: false,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut after_stream = jetstream
        .get_stream("ORDERS")
        .await
        .expect("get stream after attempted allow_message_ttl disable");
    let after = after_stream
        .info()
        .await
        .expect("typed stream info after attempted allow_message_ttl disable");
    vec![json!({
        "rejection": rejection,
        "allow_message_ttl_after": after.config.allow_message_ttl,
    })]
}

async fn run_official_update_cannot_change_allow_msg_counter_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialupdatecannotchangecounter",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let created = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_counter: false,
            ..Default::default()
        })
        .await
        .expect("create non-counter stream");
    let mut created = created;
    assert!(
        !created
            .info()
            .await
            .expect("typed info after non-counter create")
            .config
            .allow_message_counter
    );
    let rejection = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_counter: true,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut after_stream = jetstream
        .get_stream("ORDERS")
        .await
        .expect("get stream after attempted allow_message_counter change");
    let after = after_stream
        .info()
        .await
        .expect("typed stream info after attempted allow_message_counter change");
    vec![json!({
        "rejection": rejection,
        "allow_message_counter_after": after.config.allow_message_counter,
    })]
}

async fn run_official_update_cannot_disable_allow_msg_schedules_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialupdatecannotdisableschedules",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let created = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_schedules: true,
            ..Default::default()
        })
        .await
        .expect("create stream with allow_message_schedules=true");
    let mut created = created;
    let created_info = created
        .info()
        .await
        .expect("typed info after allow_message_schedules=true create");
    let rejection = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_schedules: false,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut after_stream = jetstream
        .get_stream("ORDERS")
        .await
        .expect("get stream after attempted allow_message_schedules disable");
    let after = after_stream
        .info()
        .await
        .expect("typed stream info after attempted allow_message_schedules disable");
    vec![json!({
        "created_allow_message_schedules": created_info.config.allow_message_schedules,
        "created_allow_rollup": created_info.config.allow_rollup,
        "created_deny_purge": created_info.config.deny_purge,
        "rejection": rejection,
        "allow_message_schedules_after": after.config.allow_message_schedules,
        "allow_rollup_after": after.config.allow_rollup,
        "deny_purge_after": after.config.deny_purge,
    })]
}

async fn run_official_create_schedules_cannot_use_discard_new_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialcreateschedulescannotdiscardnew",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let invalid_create = match jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_schedules: true,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut valid_stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_schedules: true,
            discard: async_nats::jetstream::stream::DiscardPolicy::Old,
            ..Default::default()
        })
        .await
        .expect("create valid schedules stream with discard old after invalid create");
    let info = valid_stream
        .info()
        .await
        .expect("valid schedules typed info");
    let discard_after = format!("{:?}", info.config.discard);
    vec![json!({
        "invalid_create": invalid_create,
        "valid_created": true,
        "discard_after": discard_after,
        "allow_message_schedules_after": info.config.allow_message_schedules,
        "allow_rollup_after": info.config.allow_rollup,
        "deny_purge_after": info.config.deny_purge,
    })]
}

async fn run_official_update_cannot_disable_allow_msg_counter_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialupdatecannotdisablecounter",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let created = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_counter: true,
            ..Default::default()
        })
        .await
        .expect("create counter-enabled stream");
    let mut created = created;
    let created_info = created
        .info()
        .await
        .expect("typed info after counter-enabled create");
    let rejection = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_counter: false,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut after_stream = jetstream
        .get_stream("ORDERS")
        .await
        .expect("get stream after attempted counter disable");
    let after = after_stream
        .info()
        .await
        .expect("typed stream info after attempted counter disable");
    vec![json!({
        "created_allow_message_counter": created_info.config.allow_message_counter,
        "rejection": rejection,
        "allow_message_counter_after": after.config.allow_message_counter,
    })]
}

async fn run_official_update_async_persist_requires_file_storage_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialupdateasyncpersistrequiresfile",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let created = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create memory stream before async persist update");
    let mut created = created;
    let created_info = created
        .info()
        .await
        .expect("typed info after memory stream create");
    let rejection = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            persist_mode: Some(async_nats::jetstream::stream::PersistenceMode::Async),
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut after_stream = jetstream
        .get_stream("ORDERS")
        .await
        .expect("get stream after attempted async persist update");
    let after = after_stream
        .info()
        .await
        .expect("typed stream info after attempted async persist update");
    vec![json!({
        "created_persist_mode": format!("{:?}", created_info.config.persist_mode),
        "rejection": rejection,
        "persist_mode_after": format!("{:?}", after.config.persist_mode),
    })]
}

async fn run_official_create_async_persist_requires_file_storage_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialcreateasyncpersistrequiresfile",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let invalid_create = match jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            persist_mode: Some(async_nats::jetstream::stream::PersistenceMode::Async),
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut valid_stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("create default memory stream after invalid async create");
    let info = valid_stream.info().await.expect("typed memory stream info");
    vec![json!({
        "invalid_create": invalid_create,
        "valid_created": true,
        "persist_mode_after": format!("{:?}", info.config.persist_mode),
    })]
}

async fn run_official_create_discard_new_per_subject_requires_positive_max_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialcreatediscardnewrequirespositive",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let invalid_create = match jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            max_messages_per_subject: -1,
            discard_new_per_subject: true,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut valid_stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            max_messages_per_subject: 1,
            discard_new_per_subject: true,
            ..Default::default()
        })
        .await
        .expect("create valid discard-new per-subject stream with max 1 after invalid create");
    let info = valid_stream
        .info()
        .await
        .expect("valid per-subject typed info");
    let discard_after = format!("{:?}", info.config.discard);
    vec![json!({
        "invalid_create": invalid_create,
        "valid_created": true,
        "discard_after": discard_after,
        "discard_new_per_subject_after": info.config.discard_new_per_subject,
        "max_messages_per_subject_after": info.config.max_messages_per_subject,
    })]
}

async fn run_official_update_enable_schedules_normalizes_rollup_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialupdateenableschedulesnormalizes",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let created = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_schedules: false,
            ..Default::default()
        })
        .await
        .expect("create ordinary non-schedules stream");
    let mut created = created;
    let created_info = created
        .info()
        .await
        .expect("typed info before schedule-enabling update");
    let updated_info = jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_schedules: true,
            ..Default::default()
        })
        .await
        .expect("enable schedules by typed stream update");
    let mut after_stream = jetstream
        .get_stream("ORDERS")
        .await
        .expect("get stream after schedule-enabling update");
    let after = after_stream
        .info()
        .await
        .expect("typed stream info after schedule-enabling update");
    vec![json!({
        "created_schedules": created_info.config.allow_message_schedules,
        "created_rollup": created_info.config.allow_rollup,
        "created_deny_purge": created_info.config.deny_purge,
        "update_response_schedules": updated_info.config.allow_message_schedules,
        "update_response_rollup": updated_info.config.allow_rollup,
        "update_response_deny_purge": updated_info.config.deny_purge,
        "fetched_schedules": after.config.allow_message_schedules,
        "fetched_rollup": after.config.allow_rollup,
        "fetched_deny_purge": after.config.deny_purge,
    })]
}

async fn run_official_update_enable_schedules_rejects_discard_new_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialupdateenableschedulesdiscardnew",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_schedules: false,
            discard: async_nats::jetstream::stream::DiscardPolicy::Old,
            ..Default::default()
        })
        .await
        .expect("create ordinary stream before invalid schedule enable");
    let rejection = match jetstream
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_schedules: true,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut after_stream = jetstream
        .get_stream("ORDERS")
        .await
        .expect("get stream after invalid schedule enable");
    let after = after_stream
        .info()
        .await
        .expect("typed stream info after invalid schedule enable");
    let discard_after = format!("{:?}", after.config.discard);
    vec![json!({
        "rejection": rejection,
        "discard_after": discard_after,
        "allow_message_schedules_after": after.config.allow_message_schedules,
        "allow_rollup_after": after.config.allow_rollup,
        "deny_purge_after": after.config.deny_purge,
    })]
}

async fn run_official_create_counter_rejects_discard_new_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialcreatecounterrejectsdiscardnew",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let invalid_create = match jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_counter: true,
            discard: async_nats::jetstream::stream::DiscardPolicy::New,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut valid_stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_counter: true,
            discard: async_nats::jetstream::stream::DiscardPolicy::Old,
            ..Default::default()
        })
        .await
        .expect("create valid counter stream with discard old after invalid create");
    let info = valid_stream.info().await.expect("valid counter typed info");
    let discard_after = format!("{:?}", info.config.discard);
    vec![json!({
        "invalid_create": invalid_create,
        "valid_created": true,
        "discard_after": discard_after,
        "allow_message_counter_after": info.config.allow_message_counter,
    })]
}

async fn run_official_create_counter_rejects_ttl_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialcreatecounterrejectsttl",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let invalid_create = match jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_counter: true,
            allow_message_ttl: true,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut valid_stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_counter: true,
            ..Default::default()
        })
        .await
        .expect("create valid counter stream after invalid counter+TTL create");
    let info = valid_stream.info().await.expect("valid counter typed info");
    vec![json!({
        "invalid_create": invalid_create,
        "valid_created": true,
        "allow_message_counter_after": info.config.allow_message_counter,
        "allow_message_ttl_after": info.config.allow_message_ttl,
    })]
}

async fn run_official_create_counter_rejects_schedules_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialcreatecounterrejectsschedules",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let invalid_create = match jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_counter: true,
            allow_message_schedules: true,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut valid_stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_counter: true,
            ..Default::default()
        })
        .await
        .expect("create valid counter stream after invalid counter+schedules create");
    let info = valid_stream.info().await.expect("valid counter typed info");
    vec![json!({
        "invalid_create": invalid_create,
        "valid_created": true,
        "allow_message_counter_after": info.config.allow_message_counter,
        "allow_message_schedules_after": info.config.allow_message_schedules,
    })]
}

async fn run_official_create_counter_requires_limits_retention_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialcreatecounterrequireslimits",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let invalid_create = match jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_counter: true,
            retention: async_nats::jetstream::stream::RetentionPolicy::Interest,
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".to_owned(),
        Err(error) => format!("error: {error:?}"),
    };
    let mut valid_stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            allow_message_counter: true,
            retention: async_nats::jetstream::stream::RetentionPolicy::Limits,
            ..Default::default()
        })
        .await
        .expect("create valid counter stream with limits retention");
    let info = valid_stream.info().await.expect("valid counter typed info");
    vec![json!({
        "invalid_create": invalid_create,
        "valid_created": true,
        "allow_message_counter_after": info.config.allow_message_counter,
        "retention_after": format!("{:?}", info.config.retention),
    })]
}

async fn run_official_update_limits_to_interest_retention_suite(
    binary: &Path,
    c: u16,
    m: u16,
    d: &Path,
) -> Vec<Value> {
    let mut child = Command::new(binary);
    child
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &c.to_string(),
            "-m",
            &m.to_string(),
            "--name",
            "officialupdateinterestretention",
            "--jetstream",
            "--store_dir",
            &d.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _g = ChildGuard(
        child
            .spawn()
            .unwrap_or_else(|e| panic!("start {}: {e}", binary.display())),
    );
    connect_with_timeout(c);
    connect_with_timeout(m);
    let client = async_nats::connect(format!("nats://127.0.0.1:{c}"))
        .await
        .expect("connect");
    let js = async_nats::jetstream::new(client);
    js.create_stream(async_nats::jetstream::stream::Config {
        name: "ORDERS".into(),
        subjects: vec!["orders.*".into()],
        storage: async_nats::jetstream::stream::StorageType::Memory,
        retention: async_nats::jetstream::stream::RetentionPolicy::Limits,
        ..Default::default()
    })
    .await
    .expect("create limits");
    let updated = js
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".into(),
            subjects: vec!["orders.*".into()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            retention: async_nats::jetstream::stream::RetentionPolicy::Interest,
            ..Default::default()
        })
        .await
        .expect("update limits to interest");
    let mut s = js.get_stream("ORDERS").await.expect("get stream");
    let info = s.info().await.expect("info");
    vec![
        json!({"updated_retention":format!("{:?}",updated.config.retention),"fetched_retention":format!("{:?}",info.config.retention)}),
    ]
}

async fn run_official_create_short_subject_delete_marker_ttl_suite(
    binary: &Path,
    c: u16,
    m: u16,
    d: &Path,
) -> Vec<Value> {
    let mut child = Command::new(binary);
    child
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &c.to_string(),
            "-m",
            &m.to_string(),
            "--name",
            "officialcreateshortdeletemarker",
            "--jetstream",
            "--store_dir",
            &d.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _g = ChildGuard(
        child
            .spawn()
            .unwrap_or_else(|e| panic!("start {}: {e}", binary.display())),
    );
    connect_with_timeout(c);
    connect_with_timeout(m);
    let client = async_nats::connect(format!("nats://127.0.0.1:{c}"))
        .await
        .expect("connect");
    let js = async_nats::jetstream::new(client);
    let invalid = match js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".into(),
            subjects: vec!["orders.*".into()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            subject_delete_marker_ttl: Some(Duration::from_millis(500)),
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".into(),
        Err(e) => format!("error: {e:?}"),
    };
    let mut valid = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".into(),
            subjects: vec!["orders.*".into()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("default create after invalid marker ttl");
    let info = valid.info().await.expect("typed info");
    vec![
        json!({"invalid_create":invalid,"valid_created":true,"marker_ttl_after":format!("{:?}",info.config.subject_delete_marker_ttl)}),
    ]
}

async fn run_official_create_valid_delete_marker_normalizes_suite(
    binary: &Path,
    c: u16,
    m: u16,
    d: &Path,
) -> Vec<Value> {
    let mut child = Command::new(binary);
    child
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &c.to_string(),
            "-m",
            &m.to_string(),
            "--name",
            "officialcreatedeletemarker",
            "--jetstream",
            "--store_dir",
            &d.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _g = ChildGuard(
        child
            .spawn()
            .unwrap_or_else(|e| panic!("start {}: {e}", binary.display())),
    );
    connect_with_timeout(c);
    connect_with_timeout(m);
    let client = async_nats::connect(format!("nats://127.0.0.1:{c}"))
        .await
        .expect("connect");
    let js = async_nats::jetstream::new(client);
    let mut stream = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".into(),
            subjects: vec!["orders.*".into()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            subject_delete_marker_ttl: Some(Duration::from_secs(1)),
            ..Default::default()
        })
        .await
        .expect("create valid subject delete marker stream");
    let info = stream.info().await.expect("typed info");
    vec![
        json!({"ttl":format!("{:?}",info.config.subject_delete_marker_ttl),"allow_ttl":info.config.allow_message_ttl,"rollup":info.config.allow_rollup,"deny_purge":info.config.deny_purge}),
    ]
}

async fn run_official_update_valid_delete_marker_normalizes_suite(
    binary: &Path,
    c: u16,
    m: u16,
    d: &Path,
) -> Vec<Value> {
    let mut child = Command::new(binary);
    child
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &c.to_string(),
            "-m",
            &m.to_string(),
            "--name",
            "officialupdatedeletemarker",
            "--jetstream",
            "--store_dir",
            &d.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _g = ChildGuard(
        child
            .spawn()
            .unwrap_or_else(|e| panic!("start {}: {e}", binary.display())),
    );
    connect_with_timeout(c);
    connect_with_timeout(m);
    let client = async_nats::connect(format!("nats://127.0.0.1:{c}"))
        .await
        .expect("connect");
    let js = async_nats::jetstream::new(client);
    js.create_stream(async_nats::jetstream::stream::Config {
        name: "ORDERS".into(),
        subjects: vec!["orders.*".into()],
        storage: async_nats::jetstream::stream::StorageType::Memory,
        ..Default::default()
    })
    .await
    .expect("ordinary create");
    let updated = js
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".into(),
            subjects: vec!["orders.*".into()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            subject_delete_marker_ttl: Some(Duration::from_secs(1)),
            ..Default::default()
        })
        .await
        .expect("valid marker TTL update");
    let mut s = js.get_stream("ORDERS").await.expect("get stream");
    let info = s.info().await.expect("info");
    vec![
        json!({"response_ttl":format!("{:?}",updated.config.subject_delete_marker_ttl),"response_allow_ttl":updated.config.allow_message_ttl,"response_rollup":updated.config.allow_rollup,"response_deny_purge":updated.config.deny_purge,"fetched_ttl":format!("{:?}",info.config.subject_delete_marker_ttl),"fetched_allow_ttl":info.config.allow_message_ttl,"fetched_rollup":info.config.allow_rollup,"fetched_deny_purge":info.config.deny_purge}),
    ]
}

async fn run_official_update_short_delete_marker_ttl_suite(
    binary: &Path,
    c: u16,
    m: u16,
    d: &Path,
) -> Vec<Value> {
    let mut child = Command::new(binary);
    child
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &c.to_string(),
            "-m",
            &m.to_string(),
            "--name",
            "officialupdateshortmarker",
            "--jetstream",
            "--store_dir",
            &d.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _g = ChildGuard(
        child
            .spawn()
            .unwrap_or_else(|e| panic!("start {}: {e}", binary.display())),
    );
    connect_with_timeout(c);
    connect_with_timeout(m);
    let client = async_nats::connect(format!("nats://127.0.0.1:{c}"))
        .await
        .expect("connect");
    let js = async_nats::jetstream::new(client);
    js.create_stream(async_nats::jetstream::stream::Config {
        name: "ORDERS".into(),
        subjects: vec!["orders.*".into()],
        storage: async_nats::jetstream::stream::StorageType::Memory,
        ..Default::default()
    })
    .await
    .expect("ordinary create");
    let result = match js
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".into(),
            subjects: vec!["orders.*".into()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            subject_delete_marker_ttl: Some(Duration::from_millis(500)),
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".into(),
        Err(e) => format!("error: {e:?}"),
    };
    let mut s = js.get_stream("ORDERS").await.expect("get stream");
    let info = s.info().await.expect("info");
    vec![
        json!({"update":result,"ttl_after":format!("{:?}",info.config.subject_delete_marker_ttl),"allow_ttl_after":info.config.allow_message_ttl,"rollup_after":info.config.allow_rollup,"deny_purge_after":info.config.deny_purge}),
    ]
}

async fn run_official_update_marker_ttl_on_ttl_enabled_stream_suite(
    binary: &Path,
    c: u16,
    m: u16,
    d: &Path,
) -> Vec<Value> {
    let mut child = Command::new(binary);
    child
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &c.to_string(),
            "-m",
            &m.to_string(),
            "--name",
            "officialupdatemarkeronenabledttl",
            "--jetstream",
            "--store_dir",
            &d.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _g = ChildGuard(
        child
            .spawn()
            .unwrap_or_else(|e| panic!("start {}: {e}", binary.display())),
    );
    connect_with_timeout(c);
    connect_with_timeout(m);
    let client = async_nats::connect(format!("nats://127.0.0.1:{c}"))
        .await
        .expect("connect");
    let js = async_nats::jetstream::new(client);
    js.create_stream(async_nats::jetstream::stream::Config {
        name: "ORDERS".into(),
        subjects: vec!["orders.*".into()],
        storage: async_nats::jetstream::stream::StorageType::Memory,
        allow_message_ttl: true,
        ..Default::default()
    })
    .await
    .expect("ttl enabled create");
    let updated = js
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".into(),
            subjects: vec!["orders.*".into()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            subject_delete_marker_ttl: Some(Duration::from_secs(1)),
            ..Default::default()
        })
        .await
        .expect("add delete marker TTL to TTL-enabled stream");
    let mut s = js.get_stream("ORDERS").await.expect("get stream");
    let info = s.info().await.expect("info");
    vec![
        json!({"response_ttl":format!("{:?}",updated.config.subject_delete_marker_ttl),"response_allow_ttl":updated.config.allow_message_ttl,"response_rollup":updated.config.allow_rollup,"response_deny_purge":updated.config.deny_purge,"fetched_ttl":format!("{:?}",info.config.subject_delete_marker_ttl),"fetched_allow_ttl":info.config.allow_message_ttl}),
    ]
}

async fn run_official_update_short_marker_on_ttl_enabled_stream_suite(
    binary: &Path,
    c: u16,
    m: u16,
    d: &Path,
) -> Vec<Value> {
    let mut child = Command::new(binary);
    child
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &c.to_string(),
            "-m",
            &m.to_string(),
            "--name",
            "officialupdateshortmarkeronenabledttl",
            "--jetstream",
            "--store_dir",
            &d.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _g = ChildGuard(
        child
            .spawn()
            .unwrap_or_else(|e| panic!("start {}: {e}", binary.display())),
    );
    connect_with_timeout(c);
    connect_with_timeout(m);
    let client = async_nats::connect(format!("nats://127.0.0.1:{c}"))
        .await
        .expect("connect");
    let js = async_nats::jetstream::new(client);
    js.create_stream(async_nats::jetstream::stream::Config {
        name: "ORDERS".into(),
        subjects: vec!["orders.*".into()],
        storage: async_nats::jetstream::stream::StorageType::Memory,
        allow_message_ttl: true,
        ..Default::default()
    })
    .await
    .expect("ttl enabled create");
    let update = match js
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".into(),
            subjects: vec!["orders.*".into()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            subject_delete_marker_ttl: Some(Duration::from_millis(500)),
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".into(),
        Err(e) => format!("error: {e:?}"),
    };
    let mut s = js.get_stream("ORDERS").await.expect("get stream");
    let info = s.info().await.expect("info");
    vec![
        json!({"update":update,"ttl_after":format!("{:?}",info.config.subject_delete_marker_ttl),"allow_ttl_after":info.config.allow_message_ttl,"rollup_after":info.config.allow_rollup}),
    ]
}

async fn run_official_create_short_duplicate_window_suite(
    binary: &Path,
    c: u16,
    m: u16,
    d: &Path,
) -> Vec<Value> {
    let mut child = Command::new(binary);
    child
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &c.to_string(),
            "-m",
            &m.to_string(),
            "--name",
            "officialcreateshortduplicatewindow",
            "--jetstream",
            "--store_dir",
            &d.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _g = ChildGuard(
        child
            .spawn()
            .unwrap_or_else(|e| panic!("start {}: {e}", binary.display())),
    );
    connect_with_timeout(c);
    connect_with_timeout(m);
    let client = async_nats::connect(format!("nats://127.0.0.1:{c}"))
        .await
        .expect("connect");
    let js = async_nats::jetstream::new(client);
    let invalid = match js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".into(),
            subjects: vec!["orders.*".into()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            duplicate_window: Duration::from_millis(50),
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".into(),
        Err(e) => format!("error: {e:?}"),
    };
    let mut valid = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".into(),
            subjects: vec!["orders.*".into()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("default create after invalid duplicate window");
    let info = valid.info().await.expect("typed info");
    vec![
        json!({"invalid_create":invalid,"valid_created":true,"duplicate_window_after_ms":info.config.duplicate_window.as_millis()}),
    ]
}

async fn run_official_update_short_duplicate_window_suite(
    binary: &Path,
    c: u16,
    m: u16,
    d: &Path,
) -> Vec<Value> {
    let mut child = Command::new(binary);
    child
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &c.to_string(),
            "-m",
            &m.to_string(),
            "--name",
            "officialupdateshortduplicatewindow",
            "--jetstream",
            "--store_dir",
            &d.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _g = ChildGuard(
        child
            .spawn()
            .unwrap_or_else(|e| panic!("start {}: {e}", binary.display())),
    );
    connect_with_timeout(c);
    connect_with_timeout(m);
    let client = async_nats::connect(format!("nats://127.0.0.1:{c}"))
        .await
        .expect("connect");
    let js = async_nats::jetstream::new(client);
    js.create_stream(async_nats::jetstream::stream::Config {
        name: "ORDERS".into(),
        subjects: vec!["orders.*".into()],
        storage: async_nats::jetstream::stream::StorageType::Memory,
        ..Default::default()
    })
    .await
    .expect("ordinary create");
    let update = match js
        .update_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".into(),
            subjects: vec!["orders.*".into()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            duplicate_window: Duration::from_millis(50),
            ..Default::default()
        })
        .await
    {
        Ok(_) => "unexpected-ok".into(),
        Err(e) => format!("error: {e:?}"),
    };
    let mut s = js.get_stream("ORDERS").await.expect("get stream");
    let info = s.info().await.expect("info");
    vec![
        json!({"update":update,"duplicate_window_after_ms":info.config.duplicate_window.as_millis()}),
    ]
}

async fn start_file_restart_server(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    dir: &Path,
) -> ChildGuard {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialfilerestart",
            "--jetstream",
            "--store_dir",
            &dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    guard
}

async fn run_official_file_restart_suite(
    binary: &Path,
    port: u16,
    monitor: u16,
    dir: &Path,
) -> Value {
    if let Err(error) = std::fs::create_dir_all(dir) {
        panic!("create {}: {error}", dir.display());
    }
    let first = start_file_restart_server(binary, port, monitor, dir).await;
    let client = async_nats::connect(format!("nats://127.0.0.1:{port}"))
        .await
        .expect("connect first");
    let js = async_nats::jetstream::new(client.clone());
    let mut stream = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::File,
            allow_direct: true,
            ..Default::default()
        })
        .await
        .expect("create file stream");
    let before = stream.info().await.expect("typed info before restart");
    js.publish("orders.1", bytes::Bytes::from_static(b"persisted-one"))
        .await
        .expect("queue publish")
        .await
        .expect("publish ack");
    drop(js);
    drop(client);
    drop(first);
    let port2 = free_port();
    let monitor2 = free_port();
    let second = start_file_restart_server(binary, port2, monitor2, dir).await;
    let client2 = async_nats::connect(format!("nats://127.0.0.1:{port2}"))
        .await
        .expect("connect restarted");
    let js2 = async_nats::jetstream::new(client2.clone());
    let mut recovered = js2
        .get_stream("ORDERS")
        .await
        .expect("get persisted stream");
    let after = recovered
        .info()
        .await
        .expect("typed info after restart")
        .clone();
    let message = recovered
        .get_raw_message(1)
        .await
        .expect("get persisted message");
    let result = json!({
        "storage_before": format!("{:?}", before.config.storage),
        "messages_before": before.state.messages,
        "messages_after": after.state.messages,
        "first_seq_after": after.state.first_sequence,
        "last_seq_after": after.state.last_sequence,
        "message_subject": message.subject.to_string(),
        "message_sequence": message.sequence,
        "message_payload": String::from_utf8_lossy(&message.payload),
        "config_subjects_after": after.config.subjects,
        "allow_direct_after": after.config.allow_direct,
    });
    drop(client2);
    drop(second);
    result
}

async fn run_official_rate_limit_nak_reserved_redelivery_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialratelimitnakredelivery",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("start {}: {e}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("connect");
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            max_message_size: 70,
            ..Default::default()
        })
        .await
        .expect("create reserved-redelivery stream");
    official_publish(&jetstream, "orders.a", b"a").await;
    official_publish(&jetstream, "orders.b", b"b").await;
    let consumer: async_nats::jetstream::consumer::PushConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::push::Config {
            durable_name: Some("R19".to_owned()),
            deliver_subject: "_INBOX.s149.delivery".to_owned(),
            filter_subject: "orders.>".to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            rate_limit: 4_000,
            ..Default::default()
        })
        .await
        .expect("create reserved-redelivery consumer");
    let mut messages = consumer
        .messages()
        .await
        .expect("subscribe reserved-redelivery messages");
    wait_push_bound(monitor_port);
    let first = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("first reserved-redelivery timeout")
        .expect("reserved-redelivery messages ended")
        .expect("first reserved-redelivery error");
    let second = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("second reserved-redelivery timeout")
        .expect("reserved-redelivery messages ended")
        .expect("second reserved-redelivery error");
    assert_eq!(first.payload.as_ref(), b"a");
    assert_eq!(second.payload.as_ref(), b"b");
    // NAK b first so the delivery goroutine reserves b's redelivery. NAK a
    // shortly afterwards; b must still be redelivered before a even though
    // a has the lower stream sequence and both are due when b's timer fires.
    second
        .ack_with(async_nats::jetstream::AckKind::Nak(None))
        .await
        .expect("NAK b first");
    client.flush().await.expect("flush NAK b");
    tokio::time::sleep(Duration::from_millis(30)).await;
    first
        .ack_with(async_nats::jetstream::AckKind::Nak(None))
        .await
        .expect("NAK a second");
    client.flush().await.expect("flush NAK a");
    let third = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("third reserved-redelivery timeout")
        .expect("reserved-redelivery messages ended")
        .expect("third reserved-redelivery error");
    assert_eq!(
        third.payload.as_ref(),
        b"b",
        "b's already-reserved redelivery must be delivered before a's later NAK redelivery"
    );
    let fourth = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("fourth reserved-redelivery timeout")
        .expect("reserved-redelivery messages ended")
        .expect("fourth reserved-redelivery error");
    assert_eq!(fourth.payload.as_ref(), b"a");
    third.ack().await.expect("ack redelivered b");
    fourth.ack().await.expect("ack redelivered a");
    client
        .flush()
        .await
        .expect("flush reserved-redelivery acks");
    wait_push_acks(monitor_port);
    let mut value = http_json(monitor_port, "/jsz?consumers=1");
    normalize(&mut value, "");
    vec![value]
}

async fn run_official_pull_max_waiting_heartbeat_suite(
    binary: &Path,
    client_port: u16,
    monitor_port: u16,
    store_dir: &Path,
) -> Vec<Value> {
    let child = Command::new(binary)
        .args([
            "-a",
            "127.0.0.1",
            "-p",
            &client_port.to_string(),
            "-m",
            &monitor_port.to_string(),
            "--name",
            "officialpullmaxwaitinghb",
            "--jetstream",
            "--store_dir",
            &store_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("start {}: {error}", binary.display()));
    let _guard = ChildGuard(child);
    connect_with_timeout(client_port);
    connect_with_timeout(monitor_port);
    let client = async_nats::connect(format!("nats://127.0.0.1:{client_port}"))
        .await
        .expect("official async-nats connect");
    let mut events = Vec::new();
    let mut observe = |path: &str| {
        let mut value = http_json(monitor_port, path);
        normalize(&mut value, "");
        events.push(value);
    };
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .create_stream(async_nats::jetstream::stream::Config {
            name: "ORDERS".to_owned(),
            subjects: vec!["orders.*".to_owned()],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create max_waiting heartbeat stream");
    let consumer: async_nats::jetstream::consumer::PullConsumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some("C1".to_owned()),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::New,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            filter_subject: "orders.>".to_owned(),
            replay_policy: async_nats::jetstream::consumer::ReplayPolicy::Instant,
            ack_wait: Duration::from_secs(30),
            max_waiting: 1,
            ..Default::default()
        })
        .await
        .expect("official nats.rs create max_waiting=1 heartbeat consumer");
    observe("/jsz?consumers=1");
    let mut first_wait = consumer
        .fetch()
        .max_messages(1)
        .expires(Duration::from_secs(2))
        .messages()
        .await
        .expect("official nats.rs first max_waiting heartbeat fetch");
    client
        .flush()
        .await
        .expect("flush first max_waiting heartbeat request");
    tokio::time::sleep(Duration::from_millis(120)).await;
    observe("/jsz?consumers=1");
    let mut second_wait = consumer
        .batch()
        .max_messages(1)
        .expires(Duration::from_secs(2))
        .heartbeat(Duration::from_millis(200))
        .messages()
        .await
        .expect("official nats.rs second max_waiting heartbeat batch");
    client
        .flush()
        .await
        .expect("flush second max_waiting heartbeat request");
    match tokio::time::timeout(Duration::from_millis(250), second_wait.next()).await {
        Err(_) => {}
        Ok(_) => panic!(
            "heartbeat-bearing request beyond max_waiting must not receive an immediate 409/end"
        ),
    }
    drop(second_wait);
    observe("/jsz?consumers=1");
    official_publish(&jetstream, "orders.new", b"hello").await;
    let message = tokio::time::timeout(Duration::from_secs(1), first_wait.next())
        .await
        .expect("first waiter did not receive hello after heartbeat-bearing overflow was dropped")
        .expect("first waiter stream ended unexpectedly")
        .expect("first waiter delivery error");
    assert_eq!(message.payload.as_ref(), b"hello");
    official_ack(&client, &message).await;
    observe("/jsz?consumers=1");
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s71_typed_push_consumer_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s71");
    let ports = four_ports();
    let reference_events = run_official_push_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_push_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S71 typed push normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S71 typed push consumer official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s72_typed_push_nak_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s72");
    let ports = four_ports();
    let reference_events = run_official_push_suite(
        &reference, ports[0], ports[1], &store_dir, true, false, false, false,
    )
    .await;
    let candidate_events = run_official_push_suite(
        &candidate, ports[2], ports[3], &store_dir, true, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S72 typed push NAK normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 4);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 4);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S72 typed push NAK redelivery official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s73_typed_push_max_ack_pending_one_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s73");
    let ports = four_ports();
    let reference_events = run_official_push_suite(
        &reference, ports[0], ports[1], &store_dir, false, true, false, false,
    )
    .await;
    let candidate_events = run_official_push_suite(
        &candidate, ports[2], ports[3], &store_dir, false, true, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S73 typed push max_ack one normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S73 typed push max_ack_pending=1 official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s74_typed_push_max_ack_pending_two_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s74");
    let ports = four_ports();
    let reference_events = run_official_push_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, true, false,
    )
    .await;
    let candidate_events = run_official_push_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, true, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S74 typed push max_ack two normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S74 typed push max_ack_pending=2 official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s75_typed_push_full_refill_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s75");
    let ports = four_ports();
    let reference_events = run_official_push_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, true,
    )
    .await;
    let candidate_events = run_official_push_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, true,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S75 typed push full refill normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_ack_pending"], 2);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S75 typed push full two-slot refill official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s76_typed_push_ack_wait_timer_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s76");
    let ports = four_ports();
    let reference_events =
        run_official_push_ack_wait_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_push_ack_wait_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S76 typed push ack_wait normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 4);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(
        detail(1)["ack_floor"],
        json!({
            "consumer_seq": 0,
            "stream_seq": 0
        })
    );
    assert_eq!(detail(1)["num_redelivered"], 2);
    assert_eq!(detail(1)["num_ack_pending"], 2);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 4);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 4);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 5);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 5);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S76 typed push ack_wait timer redelivery official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s77_typed_push_max_deliver_one_timer_exhaustion_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s77");
    let ports = four_ports();
    let reference_events =
        run_official_push_max_deliver_one_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_push_max_deliver_one_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S77 typed push max_deliver=1 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S77 typed push max_deliver=1 timer exhaustion official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s78_typed_push_delayed_nak_timer_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s78");
    let ports = four_ports();
    let reference_events =
        run_official_push_delayed_nak_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_push_delayed_nak_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S78 typed push delayed NAK normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_redelivered"], 1);
    assert_eq!(detail(1)["num_ack_pending"], 2);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 4);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 4);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S78 typed push delayed NAK timer official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s79_deliver_by_start_sequence_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s79");
    let ports = four_ports();
    let reference_events =
        run_official_deliver_by_start_sequence_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let candidate_events =
        run_official_deliver_by_start_sequence_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S79 by_start_sequence normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 4);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 4);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S79 deliver by start sequence official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s80_deliver_by_start_time_push_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s80");
    let ports = four_ports();
    let reference_events =
        run_official_deliver_by_start_time_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_deliver_by_start_time_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S80 by_start_time normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 2);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 4);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 4);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S80 deliver by start time push official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s81_typed_push_deliver_group_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s81");
    let ports = four_ports();
    let reference_events =
        run_official_push_deliver_group_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_push_deliver_group_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S81 typed push deliver_group normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert!(detail(0).get("push_bound").is_none());
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["push_bound"], true);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 32);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 32);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 32);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 32);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["push_bound"], true);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S81 typed push deliver_group queue distribution official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s82_typed_push_unbind_and_rebind_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s82");
    let ports = four_ports();
    let reference_events =
        run_official_push_rebind_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_push_rebind_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 5);
    assert_eq!(candidate_events.len(), 5);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S82 typed push rebind normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert!(detail(0).get("push_bound").is_none());
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["push_bound"], true);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert!(detail(2).get("push_bound").is_none());
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["push_bound"], true);
    assert_eq!(detail(4)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(4)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(4)["num_redelivered"], 0);
    assert_eq!(detail(4)["num_ack_pending"], 0);
    assert_eq!(detail(4)["num_pending"], 0);
    assert_eq!(detail(4)["push_bound"], true);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S82 typed push unbind and rebind official nats.rs client reference differential: PASS (5 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s83_typed_push_headers_only_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s83");
    let ports = four_ports();
    let reference_events =
        run_official_push_headers_only_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_push_headers_only_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S83 typed push headers_only normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 2);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["push_bound"], true);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["push_bound"], true);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S83 typed push headers_only Nats-Msg-Size official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s84_pull_last_per_subject_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s84");
    let ports = four_ports();
    let reference_events =
        run_official_pull_last_per_subject_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_pull_last_per_subject_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S84 last_per_subject normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(1)["num_pending"], 4);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 4);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 7);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 4);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 7);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S84 pull last_per_subject initial snapshot plus post-create messages official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s85_pull_last_per_subject_deleted_snapshot_official_nats_rs_client_reference_differential()
{
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s85");
    let ports = four_ports();
    let reference_events = run_official_pull_last_per_subject_deleted_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_last_per_subject_deleted_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S85 deleted last_per_subject normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(1)["num_pending"], 3);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 4);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 8);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 4);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 8);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S85 pull last_per_subject deleted snapshot skip plus post-create messages official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s92_pull_last_per_subject_ttl_expiry_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s92");
    let ports = four_ports();
    let reference_events =
        run_official_pull_last_per_subject_ttl_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let candidate_events =
        run_official_pull_last_per_subject_ttl_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S92 ttl last_per_subject normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 7);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 7);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 8);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 8);
    assert_eq!(detail(3)["num_waiting"], 0);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S92 pull last_per_subject TTL expiry prunes snapshot entries and avoids duplicate later delivery official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s93_pull_last_per_subject_partial_snapshot_max_ack_one_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s93");
    let ports = four_ports();
    let reference_events = run_official_pull_last_per_subject_max_ack_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_last_per_subject_max_ack_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 6);
    assert_eq!(candidate_events.len(), 6);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S93 last_per_subject max_ack normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 4);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 4);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 4);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 5);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 4);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    assert_eq!(detail(4)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(4)["delivered"]["stream_seq"], 5);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 5);
    assert_eq!(detail(4)["num_pending"], 0);
    assert_eq!(detail(4)["num_ack_pending"], 0);
    assert_eq!(detail(5)["delivered"]["consumer_seq"], 4);
    assert_eq!(detail(5)["delivered"]["stream_seq"], 7);
    assert_eq!(detail(5)["ack_floor"]["consumer_seq"], 4);
    assert_eq!(detail(5)["ack_floor"]["stream_seq"], 7);
    assert_eq!(detail(5)["num_waiting"], 0);
    assert_eq!(detail(5)["num_redelivered"], 0);
    assert_eq!(detail(5)["num_pending"], 0);
    assert_eq!(detail(5)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S93 pull last_per_subject partial snapshot delivery with max_ack_pending=1 and post-snapshot updates official nats.rs client reference differential: PASS (6 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s94_pull_filter_subjects_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s94");
    let ports = four_ports();
    let reference_events =
        run_official_pull_filter_subjects_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_pull_filter_subjects_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S94 filter_subjects normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_pending"], 3);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 4);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 4);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S94 pull filter_subjects multi-filter excludes nonmatching subject and updates pending official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s95_push_filter_subjects_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s95");
    let ports = four_ports();
    let reference_events =
        run_official_push_filter_subjects_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_push_filter_subjects_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 2);
    assert_eq!(candidate_events.len(), 2);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S95 push filter_subjects normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 3);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 4);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 4);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_redelivered"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S95 push filter_subjects multi-filter delivers only matching subjects and acknowledges all official nats.rs client reference differential: PASS (2 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s96_pull_consumer_update_ack_wait_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s96");
    let ports = four_ports();
    let reference_events = run_official_pull_consumer_update_ack_wait_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_consumer_update_ack_wait_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S96 consumer update normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["num_waiting"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    assert_eq!(
        reference_events[1]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[2..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S96 pull consumer update ack_wait to 300ms shortens pending redelivery timer official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s97_pull_consumer_update_max_ack_pending_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s97");
    let ports = four_ports();
    let reference_events =
        run_official_pull_consumer_update_max_ack_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let candidate_events =
        run_official_pull_consumer_update_max_ack_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S97 consumer update max_ack normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_pending"], 2);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 2);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(3)["num_waiting"], 0);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    assert_eq!(
        reference_events[1]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[2..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S97 pull consumer update max_ack_pending 1→2 unblocks second delivery without ACK official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s98_pull_consumer_update_filter_subject_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s98");
    let ports = four_ports();
    let reference_events =
        run_official_pull_consumer_update_filter_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let candidate_events =
        run_official_pull_consumer_update_filter_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S98 consumer update filter normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(3)["num_waiting"], 0);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    assert_eq!(
        reference_events[1]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[2..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S98 pull consumer update filter orders.a→orders.b recalculates pending and delivers newly matching history official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s99_pull_consumer_update_max_deliver_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s99");
    let ports = four_ports();
    let reference_events = run_official_pull_consumer_update_max_deliver_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_consumer_update_max_deliver_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S99 consumer update max_deliver normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_waiting"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    for event in &reference_events[..2] {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    for event in &reference_events[2..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S99 pull consumer update max_deliver 1→2 before exhaustion allows due redelivery official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s100_pull_consumer_update_rejects_immutable_deliver_policy_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s100");
    let ports = four_ports();
    let reference_events = run_official_pull_consumer_update_reject_immutable_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_consumer_update_reject_immutable_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S100 consumer update reject normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":3,"errors":1,"level":5}));
    }
    eprintln!(
        "S100 pull consumer update rejecting immutable deliver_policy leaves consumer usable official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s101_pull_consumer_update_headers_only_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s101");
    let ports = four_ports();
    let reference_events = run_official_pull_consumer_update_headers_only_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_consumer_update_headers_only_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S101 consumer update headers_only normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S101 pull consumer update headers_only true returns empty payload with Nats-Msg-Size header official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s102_pull_consumer_update_rejects_immutable_max_waiting_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s102");
    let ports = four_ports();
    let reference_events = run_official_pull_consumer_update_reject_max_waiting_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_consumer_update_reject_max_waiting_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S102 consumer update reject max_waiting normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":3,"errors":1,"level":5}));
    }
    eprintln!(
        "S102 pull consumer update rejecting immutable max_waiting keeps consumer usable official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s103_pull_consumer_update_description_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s103");
    let ports = four_ports();
    let reference_events = run_official_pull_consumer_update_description_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_consumer_update_description_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S103 consumer update description normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    assert_eq!(
        reference_events[1]["api"],
        json!({"total":3,"errors":0,"level":5})
    );
    assert_eq!(
        reference_events[2]["api"],
        json!({"total":4,"errors":0,"level":5})
    );
    eprintln!(
        "S103 pull consumer update description before→after reflected in info leaves consumer usable official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s104_pull_consumer_update_metadata_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s104");
    let ports = four_ports();
    let reference_events = run_official_pull_consumer_update_metadata_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_consumer_update_metadata_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S104 consumer update metadata normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    assert_eq!(
        reference_events[1]["api"],
        json!({"total":3,"errors":0,"level":5})
    );
    assert_eq!(
        reference_events[2]["api"],
        json!({"total":4,"errors":0,"level":5})
    );
    eprintln!(
        "S104 pull consumer update metadata env before→after reflected in info leaves consumer usable official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s105_push_consumer_update_ack_wait_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s105");
    let ports = four_ports();
    let reference_events = run_official_push_consumer_update_ack_wait_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_push_consumer_update_ack_wait_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S105 push consumer update ack_wait normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_waiting"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    for event in &reference_events[..2] {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    for event in &reference_events[2..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S105 push consumer update ack_wait 30s→300ms triggers active redelivery timer official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s106_push_consumer_update_deliver_subject_official_nats_rs_client_reference_differential()
{
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s106");
    let ports = four_ports();
    let reference_events = run_official_push_consumer_update_deliver_subject_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_push_consumer_update_deliver_subject_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S106 push consumer update deliver_subject normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert!(detail(0).get("push_bound").is_none());
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(1)["push_bound"], true);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["push_bound"], true);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S106 push consumer update deliver_subject old→updated inbox rebinds existing interest and delivers/ACKs official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s107_push_consumer_update_deliver_subject_late_interest_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s107");
    let ports = four_ports();
    let reference_events = run_official_push_consumer_update_deliver_subject_late_interest_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_push_consumer_update_deliver_subject_late_interest_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S107 push consumer update late interest normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    for index in [0, 1] {
        assert_eq!(detail(index)["delivered"]["consumer_seq"], 0);
        assert_eq!(detail(index)["delivered"]["stream_seq"], 0);
        assert!(detail(index).get("push_bound").is_none());
        assert_eq!(detail(index)["num_pending"], 0);
        assert_eq!(detail(index)["num_ack_pending"], 0);
    }
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(2)["push_bound"], true);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["push_bound"], true);
    assert_eq!(detail(3)["num_waiting"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S107 push consumer update deliver_subject with late interest binds later and delivers/ACKs official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s108_push_consumer_update_max_ack_pending_official_nats_rs_client_reference_differential()
{
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s108");
    let ports = four_ports();
    let reference_events = run_official_push_consumer_update_max_ack_pending_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_push_consumer_update_max_ack_pending_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 5);
    assert_eq!(candidate_events.len(), 5);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S108 push consumer update max_ack_pending normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["push_bound"], true);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 2);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 2);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(4)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(4)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(4)["push_bound"], true);
    assert_eq!(detail(4)["num_waiting"], 0);
    assert_eq!(detail(4)["num_pending"], 0);
    assert_eq!(detail(4)["num_ack_pending"], 0);
    for event in &reference_events[..2] {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    for event in &reference_events[2..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S108 push consumer update max_ack_pending 1→2 unblocks second delivery and allows third after ACKs official nats.rs client reference differential: PASS (5 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s109_push_consumer_update_filter_subject_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s109");
    let ports = four_ports();
    let reference_events =
        run_official_push_consumer_update_filter_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let candidate_events =
        run_official_push_consumer_update_filter_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 7);
    assert_eq!(candidate_events.len(), 7);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S109 push consumer update filter normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["push_bound"], true);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["push_bound"], true);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["push_bound"], true);
    assert_eq!(detail(4)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(4)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(4)["num_ack_pending"], 2);
    assert_eq!(detail(5)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(5)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(5)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(5)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(5)["num_ack_pending"], 2);
    assert_eq!(detail(6)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(6)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(6)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(6)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(6)["num_waiting"], 0);
    assert_eq!(detail(6)["num_pending"], 0);
    assert_eq!(detail(6)["num_ack_pending"], 0);
    assert_eq!(detail(6)["push_bound"], true);
    for event in &reference_events[..3] {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    for event in &reference_events[3..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S109 push filter nonmatching publish stays muted, filter update waits for new b2 signal then delivers historical b1 and new b2 official nats.rs client reference differential: PASS (7 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s110_push_consumer_update_deliver_subject_force_expire_pending_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s110");
    let ports = four_ports();
    let reference_events = run_official_push_consumer_update_deliver_subject_force_expire_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_push_consumer_update_deliver_subject_force_expire_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S110 push deliver_subject force expiry normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 1);
    assert_eq!(detail(0)["push_bound"], true);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(2)["num_redelivered"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_waiting"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    assert_eq!(
        reference_events[1]["api"],
        json!({"total":3,"errors":1,"level":5})
    );
    for event in &reference_events[2..] {
        assert_eq!(event["api"], json!({"total":4,"errors":1,"level":5}));
    }
    eprintln!(
        "S110 push update deliver_subject rejects bound old destination then, after unsubscribe, forces pending expiry/redelivery on new path official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s111_push_consumer_update_reserved_deliver_subject_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s111");
    let ports = four_ports();
    let reference_events = run_official_push_consumer_update_reserved_deliver_subject_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_push_consumer_update_reserved_deliver_subject_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S111 push reserved deliver_subject normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    for index in [0, 1] {
        assert_eq!(detail(index)["delivered"]["consumer_seq"], 0);
        assert_eq!(detail(index)["delivered"]["stream_seq"], 0);
        assert!(detail(index).get("push_bound").is_none());
        assert_eq!(detail(index)["num_pending"], 0);
        assert_eq!(detail(index)["num_ack_pending"], 0);
    }
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["push_bound"], true);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_waiting"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":3,"errors":1,"level":5}));
    }
    eprintln!(
        "S111 push update reserved $JS.API deliver_subject is rejected and original old path remains usable official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s112_pull_consumer_update_to_push_rejected_official_nats_rs_client_reference_differential()
{
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s112");
    let ports = four_ports();
    let reference_events = run_official_pull_consumer_update_to_push_rejected_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_consumer_update_to_push_rejected_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S112 pull->push rejection normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert!(detail(0).get("push_bound").is_none());
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 0);
    assert!(detail(1).get("push_bound").is_none());
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":3,"errors":1,"level":5}));
    }
    eprintln!(
        "S112 pull consumer update with push deliver_subject is rejected and existing pull remains usable official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s113_push_consumer_update_to_pull_rejected_official_nats_rs_client_reference_differential()
{
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s113");
    let ports = four_ports();
    let reference_events = run_official_push_consumer_update_to_pull_rejected_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_push_consumer_update_to_pull_rejected_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S113 push->pull rejection normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    for index in [0, 1] {
        assert_eq!(detail(index)["delivered"]["consumer_seq"], 0);
        assert_eq!(detail(index)["delivered"]["stream_seq"], 0);
        assert!(detail(index).get("push_bound").is_none());
        assert_eq!(detail(index)["num_pending"], 0);
        assert_eq!(detail(index)["num_ack_pending"], 0);
    }
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["push_bound"], true);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_waiting"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":3,"errors":1,"level":5}));
    }
    eprintln!(
        "S113 push consumer update omitting deliver_subject is rejected and original push remains usable official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s114_push_consumer_update_deliver_subject_skips_max_deliver_one_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s114");
    let ports = four_ports();
    let reference_events = run_official_push_consumer_update_deliver_subject_skip_exhausted_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_push_consumer_update_deliver_subject_skip_exhausted_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S114 deliver_subject skip max_deliver normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 1);
    assert_eq!(detail(0)["push_bound"], true);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["push_bound"], true);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S114 deliver_subject update skips force-expiry for max_deliver=1 pending and ACK accepted while floor stays0/0 official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s115_push_consumer_update_deliver_subject_force_expires_delayed_nak_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s115");
    let ports = four_ports();
    let reference_events =
        run_official_push_consumer_update_deliver_subject_force_expires_delayed_nak_suite(
            &reference, ports[0], ports[1], &store_dir,
        )
        .await;
    let candidate_events =
        run_official_push_consumer_update_deliver_subject_force_expires_delayed_nak_suite(
            &candidate, ports[2], ports[3], &store_dir,
        )
        .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S115 delayed NAK deliver_subject normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 1);
    assert_eq!(detail(0)["num_redelivered"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_redelivered"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S115 deliver_subject update force-expires a delayed NAK pending and redelivers immediately on the new path official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s116_push_consumer_update_max_ack_pending_decrease_preserves_inflight_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s116");
    let ports = four_ports();
    let reference_events = run_official_push_consumer_update_max_ack_pending_decrease_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_push_consumer_update_max_ack_pending_decrease_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 5);
    assert_eq!(candidate_events.len(), 5);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S116 decrease max_ack_pending normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    for index in [0, 1] {
        assert_eq!(detail(index)["delivered"]["consumer_seq"], 2);
        assert_eq!(detail(index)["delivered"]["stream_seq"], 2);
        assert_eq!(detail(index)["ack_floor"]["consumer_seq"], 0);
        assert_eq!(detail(index)["ack_floor"]["stream_seq"], 0);
        assert_eq!(detail(index)["num_ack_pending"], 2);
        assert_eq!(detail(index)["num_pending"], 0);
    }
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(4)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(4)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(4)["num_waiting"], 0);
    assert_eq!(detail(4)["num_pending"], 0);
    assert_eq!(detail(4)["num_ack_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":3,"errors":0,"level":5}));
    }
    eprintln!(
        "S116 push max_ack_pending decrease 2→1 preserves both in-flight pendings and refills only after both ACKs official nats.rs client reference differential: PASS (5 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s117_pull_fetch_max_bytes_stops_before_oversize_message_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s117");
    let ports = four_ports();
    let reference_events =
        run_official_pull_fetch_max_bytes_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_pull_fetch_max_bytes_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 2);
    assert_eq!(candidate_events.len(), 2);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S117 pull max_bytes normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 2);
    assert_eq!(detail(0)["num_pending"], 1);
    assert_eq!(detail(0)["num_waiting"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(1)["num_waiting"], 0);
    eprintln!(
        "S117 pull fetch max_bytes=130 delivers a,b then rejects oversize c with status, leaving c pending official nats.rs client reference differential: PASS (2 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s118_pull_waiting_fetch_max_bytes_accumulates_across_wakes_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s118");
    let ports = four_ports();
    let reference_events =
        run_official_pull_fetch_max_bytes_waiting_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let candidate_events =
        run_official_pull_fetch_max_bytes_waiting_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 2);
    assert_eq!(candidate_events.len(), 2);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S118 waiting pull max_bytes normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 2);
    assert_eq!(detail(0)["num_pending"], 1);
    assert_eq!(detail(0)["num_waiting"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(1)["num_waiting"], 0);
    eprintln!(
        "S118 waiting pull fetch max_bytes=130 accumulates a,b across separate publish wakes and rejects oversize c official nats.rs client reference differential: PASS (2 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s119_pull_waiting_timeout_and_heartbeat_report_nonzero_pending_bytes_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s119");
    let ports = four_ports();
    let reference_events = run_official_pull_waiting_pending_bytes_status_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_waiting_pending_bytes_status_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 2);
    assert_eq!(candidate_events.len(), 2);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S119 pending-bytes status normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_waiting"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_waiting"], 1);
    eprintln!(
        "S119 pull waiting timeout reports Pending-Messages5/Pending-Bytes130 and idle heartbeat reports Last-Consumer/Last-Stream0 without pending headers official nats.rs client reference differential: PASS (2 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s120_pull_max_request_batch_bytes_expires_rejections_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s120");
    let ports = four_ports();
    let reference_events =
        run_official_pull_max_request_limits_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let candidate_events =
        run_official_pull_max_request_limits_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S120 max_request limits normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    for index in 0..4 {
        assert_eq!(detail(index)["delivered"]["consumer_seq"], 0);
        assert_eq!(detail(index)["delivered"]["stream_seq"], 0);
        assert_eq!(detail(index)["ack_floor"]["consumer_seq"], 0);
        assert_eq!(detail(index)["ack_floor"]["stream_seq"], 0);
        assert_eq!(detail(index)["num_ack_pending"], 0);
        assert_eq!(detail(index)["num_pending"], 0);
        assert_eq!(detail(index)["num_waiting"], 0);
    }
    eprintln!(
        "S120 pull max_request batch/bytes/expires over-limit requests receive exact 409 descriptions; equal limits remain valid and time out official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s121_pull_waiting_heartbeat_reports_last_delivered_sequences_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s121");
    let ports = four_ports();
    let reference_events = run_official_pull_waiting_heartbeat_after_delivery_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_waiting_heartbeat_after_delivery_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S121 delivered heartbeat normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    for index in [0, 1] {
        assert_eq!(detail(index)["delivered"]["consumer_seq"], 2);
        assert_eq!(detail(index)["delivered"]["stream_seq"], 2);
        assert_eq!(detail(index)["ack_floor"]["consumer_seq"], 0);
        assert_eq!(detail(index)["ack_floor"]["stream_seq"], 0);
        assert_eq!(detail(index)["num_ack_pending"], 2);
        assert_eq!(detail(index)["num_pending"], 0);
        assert_eq!(detail(index)["num_waiting"], 1);
    }
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 3);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["num_waiting"], 0);
    eprintln!(
        "S121 pull waiting heartbeat after partial delivery reports Nats-Last-Consumer2/Last-Stream2 then remaining message completes batch official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s122_pull_consumer_update_max_request_limits_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s122");
    let ports = four_ports();
    let reference_events = run_official_pull_update_max_request_limits_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_update_max_request_limits_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 5);
    assert_eq!(candidate_events.len(), 5);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S122 update max_request limits normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    for index in 0..5 {
        assert_eq!(detail(index)["delivered"]["consumer_seq"], 0);
        assert_eq!(detail(index)["delivered"]["stream_seq"], 0);
        assert_eq!(detail(index)["num_ack_pending"], 0);
        assert_eq!(detail(index)["num_pending"], 0);
        assert_eq!(detail(index)["num_waiting"], 0);
    }
    eprintln!(
        "S122 pull consumer update max_batch2→5/max_bytes200→300/max_expires500ms→1s changes enforcement and info config official nats.rs client reference differential: PASS (5 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s123_pull_consumer_update_clears_max_request_limits_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s123");
    let ports = four_ports();
    let reference_events = run_official_pull_update_clears_max_request_limits_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_update_clears_max_request_limits_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 2);
    assert_eq!(candidate_events.len(), 2);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S123 clear max_request limits normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    for index in 0..2 {
        assert_eq!(detail(index)["delivered"]["consumer_seq"], 0);
        assert_eq!(detail(index)["delivered"]["stream_seq"], 0);
        assert_eq!(detail(index)["ack_floor"]["consumer_seq"], 0);
        assert_eq!(detail(index)["ack_floor"]["stream_seq"], 0);
        assert_eq!(detail(index)["num_ack_pending"], 0);
        assert_eq!(detail(index)["num_pending"], 0);
        assert_eq!(detail(index)["num_waiting"], 0);
    }
    eprintln!(
        "S123 pull consumer update omitting max_request limits clears 2/200/500ms and allows batch4/max_bytes250/expires800ms to wait/time out official nats.rs client reference differential: PASS (2 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s124_pull_consumer_update_clears_headers_only_description_metadata_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s124");
    let ports = four_ports();
    let reference_events = run_official_pull_update_clears_headers_only_description_metadata_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_update_clears_headers_only_description_metadata_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S124 clear consumer fields normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    eprintln!(
        "S124 pull consumer update clears headers_only true→false, description before→empty and metadata env before→removed; full payload delivered official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s125_pull_consumer_update_filter_subjects_array_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s125");
    let ports = four_ports();
    let reference_events = run_official_pull_filter_subjects_array_update_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_filter_subjects_array_update_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S125 filter_subjects array update normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_pending"], 2);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    eprintln!(
        "S125 pull consumer update filter_subjects [orders.a]→[orders.b,orders.c] recalculates pending and delivers both newly matching messages official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s126_push_consumer_update_filter_subjects_array_waits_for_new_signal_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s126");
    let ports = four_ports();
    let reference_events = run_official_push_filter_subjects_array_update_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_push_filter_subjects_array_update_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S126 push filter_subjects array update normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_pending"], 2);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 4);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 4);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 4);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 4);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    eprintln!(
        "S126 push update filter_subjects [orders.a]→[orders.b,orders.c] stays silent until matching publish d then delivers historical b,c and new d official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s127_push_update_all_reserved_destination_prefixes_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s127");
    let ports = four_ports();
    let reference_events = run_official_push_update_all_reserved_prefixes_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_push_update_all_reserved_prefixes_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S127 reserved prefixes normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    for index in [0, 1] {
        assert_eq!(detail(index)["delivered"]["consumer_seq"], 0);
        assert_eq!(detail(index)["delivered"]["stream_seq"], 0);
        assert!(detail(index).get("push_bound").is_none());
        assert_eq!(detail(index)["num_ack_pending"], 0);
        assert_eq!(detail(index)["num_pending"], 0);
    }
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(2)["push_bound"], true);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    eprintln!(
        "S127 push updates to _R_./_GR_. /$GR./$JS.ACK/FC/SNAPSHOT/EVENT/$JS.domain.API reserved destinations all reject and old path stays usable official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s128_push_consumer_update_clears_headers_only_description_metadata_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s128");
    let ports = four_ports();
    let reference_events = run_official_push_update_clears_headers_only_description_metadata_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_push_update_clears_headers_only_description_metadata_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S128 push clear fields normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["push_bound"], true);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    eprintln!(
        "S128 push consumer update clears headers_only/description/metadata and delivers full payload; ACK advances floor official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s129_pull_consumer_update_clears_filter_subjects_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s129");
    let ports = four_ports();
    let reference_events =
        run_official_pull_filter_subjects_clear_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let candidate_events =
        run_official_pull_filter_subjects_clear_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S129 clear filter_subjects normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_pending"], 2);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    eprintln!(
        "S129 pull consumer update omitting filter_subjects clears [orders.a] and delivers historical b,c official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s130_push_consumer_update_rate_sample_inactive_config_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s130");
    let ports = four_ports();
    let reference_events = run_official_push_update_rate_sample_inactive_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_push_update_rate_sample_inactive_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 2);
    assert_eq!(candidate_events.len(), 2);
    if candidate_events[0] != reference_events[0] {
        let mut differences = Vec::new();
        json_differences(
            &reference_events[0],
            &candidate_events[0],
            "",
            &mut differences,
        );
        panic!(
            "official nats.rs S130 rate/sample/inactive config update differs from nats-server v2.15.4: {differences:#?}"
        );
    }
    let detail =
        &reference_events[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["delivered"]["consumer_seq"], 0);
    assert_eq!(detail["delivered"]["stream_seq"], 0);
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_pending"], 0);
    assert_eq!(detail["num_waiting"], 0);
    eprintln!(
        "S130 push consumer update propagates rate/sample/inactive values and clears them when omitted; only config propagation validated official nats.rs client reference differential: PASS (2 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s131_pull_consumer_create_rate_limit_rejected_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s131");
    let ports = four_ports();
    let reference_events = run_official_pull_rate_limit_create_rejection_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_pull_rate_limit_create_rejection_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S131 pull rate-limit rejection normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let consumers =
        reference_events[1]["account_details"][0]["stream_detail"][0]["consumer_detail"]
            .as_array()
            .expect("consumer detail array");
    assert_eq!(consumers.len(), 1);
    assert_eq!(consumers[0]["name"], "C1");
    assert_eq!(consumers[0]["delivered"]["consumer_seq"], 0);
    assert_eq!(consumers[0]["num_pending"], 0);
    let updated_consumers =
        reference_events[2]["account_details"][0]["stream_detail"][0]["consumer_detail"]
            .as_array()
            .expect("updated consumer detail array");
    assert_eq!(updated_consumers.len(), 1);
    assert_eq!(
        updated_consumers[0]["config"]
            .get("rate_limit_bps")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        0
    );
    assert_eq!(updated_consumers[0]["delivered"]["consumer_seq"], 0);
    eprintln!(
        "S131 pull consumer creation and update with rate_limit are both rejected; no-rate creation stays unchanged official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s132_inactive_threshold_expires_ephemeral_and_durable_consumers_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s132");
    let ports = four_ports();
    let reference_events =
        run_official_inactive_threshold_expiry_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let candidate_events =
        run_official_inactive_threshold_expiry_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 1);
    assert_eq!(candidate_events.len(), 1);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S132 inactive threshold normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = &reference_events[0]["account_details"][0]["stream_detail"][0];
    assert!(
        detail
            .get("consumer_detail")
            .and_then(Value::as_array)
            .is_none_or(Vec::is_empty)
    );
    eprintln!(
        "S132 both explicitly named ephemeral E1 and durable D1 with inactive_threshold=1s expire after inactivity official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s133_pull_request_refreshes_inactive_threshold_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s133");
    let ports = four_ports();
    let reference_events = run_official_inactive_pull_request_refresh_suite(
        &reference, ports[0], ports[1], &store_dir,
    )
    .await;
    let candidate_events = run_official_inactive_pull_request_refresh_suite(
        &candidate, ports[2], ports[3], &store_dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 1);
    assert_eq!(candidate_events.len(), 1);
    if candidate_events[0] != reference_events[0] {
        let mut differences = Vec::new();
        json_differences(
            &reference_events[0],
            &candidate_events[0],
            "",
            &mut differences,
        );
        panic!(
            "official nats.rs S133 pull request inactivity refresh differs from nats-server v2.15.4: {differences:#?}"
        );
    }
    let detail =
        &reference_events[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "E2");
    assert_eq!(detail["num_pending"], 0);
    assert_eq!(detail["num_waiting"], 1);
    eprintln!(
        "S133 waiting pull request at 500ms refreshes inactive_threshold=1s so E2 remains at 1.2s with num_waiting=1 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s134_ack_refreshes_inactive_threshold_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s134");
    let ports = four_ports();
    let reference_events =
        run_official_inactive_ack_refresh_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_inactive_ack_refresh_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 1);
    assert_eq!(candidate_events.len(), 1);
    if candidate_events[0] != reference_events[0] {
        let mut differences = Vec::new();
        json_differences(
            &reference_events[0],
            &candidate_events[0],
            "",
            &mut differences,
        );
        panic!(
            "official nats.rs S134 ACK inactivity refresh differs from nats-server v2.15.4: {differences:#?}"
        );
    }
    let detail =
        &reference_events[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "P3");
    assert_eq!(detail["delivered"]["consumer_seq"], 1);
    assert_eq!(detail["delivered"]["stream_seq"], 1);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_pending"], 0);
    eprintln!(
        "S134 ACK at 600ms refreshes inactive_threshold=1s so ephemeral push P3 remains at 1.3s after delivery with floor1/1 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s135_expired_pull_request_refreshes_inactive_threshold_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s135");
    let ports = four_ports();
    let reference_events =
        run_official_inactive_timeout_refresh_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let candidate_events =
        run_official_inactive_timeout_refresh_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 1);
    assert_eq!(candidate_events.len(), 1);
    if candidate_events[0] != reference_events[0] {
        let mut differences = Vec::new();
        json_differences(
            &reference_events[0],
            &candidate_events[0],
            "",
            &mut differences,
        );
        panic!(
            "official nats.rs S135 pull timeout inactivity refresh differs from nats-server v2.15.4: {differences:#?}"
        );
    }
    let detail =
        &reference_events[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "E5");
    assert_eq!(detail["delivered"]["consumer_seq"], 0);
    assert_eq!(detail["num_waiting"], 0);
    assert_eq!(detail["num_pending"], 0);
    eprintln!(
        "S135 pull request expires with 408 at 1.2s, refreshes inactive_threshold=2s so E5 remains at 2.3s from creation official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s136_default_inactive_threshold_expires_ephemeral_not_durable_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s136");
    let ports = four_ports();
    let a =
        run_official_default_inactive_threshold_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let b =
        run_official_default_inactive_threshold_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S136 default inactive mismatch: {d:#?}");
    }
    let cs = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"];
    let names: Vec<&str> = cs
        .as_array()
        .expect("consumers")
        .iter()
        .filter_map(|v| v["name"].as_str())
        .collect();
    assert_eq!(names, vec!["D6"]);
    eprintln!(
        "S136 ephemeral E6 and durable D6 created with threshold20s then updated omitting it: E6 falls back to 5s default and expires, durable D6 remains after 6.5s official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s137_inactive_threshold_update_restarts_deadline_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s137");
    let ports = four_ports();
    let a = run_official_inactive_update_restart_suite(&reference, ports[0], ports[1], &store_dir)
        .await;
    let b = run_official_inactive_update_restart_suite(&candidate, ports[2], ports[3], &store_dir)
        .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S137 update restart mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "D7");
    assert_eq!(detail["delivered"]["consumer_seq"], 0);
    eprintln!(
        "S137 durable D7 created without threshold, update at 700ms sets inactive_threshold=1s and restarts deadline so D7 remains 600ms after update official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s138_rate_limit_token_bucket_paces_push_delivery_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s138");
    let ports = four_ports();
    let a = run_official_rate_limit_burst_pacing_suite(&reference, ports[0], ports[1], &store_dir)
        .await;
    let b = run_official_rate_limit_burst_pacing_suite(&candidate, ports[2], ports[3], &store_dir)
        .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S138 rate limit pacing mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R8");
    assert_eq!(detail["delivered"]["consumer_seq"], 5);
    assert_eq!(detail["delivered"]["stream_seq"], 5);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 5);
    assert_eq!(detail["num_ack_pending"], 0);
    eprintln!(
        "S138 rate_limit=4000bps burst=max_msg_size70 delivers first immediately, paces second >=45ms later then third/fourth/fifth each >=25ms after previous; final delivered5/5 floor5/5 ackpending0 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s139_rate_limit_paces_nak_redelivery_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s139");
    let ports = four_ports();
    let a =
        run_official_rate_limit_redelivery_pacing_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let b =
        run_official_rate_limit_redelivery_pacing_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S139 rate-limit redelivery pacing mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R9");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 1);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["num_ack_pending"], 0);
    eprintln!(
        "S139 rate_limit=4000bps burst70 paces NAK redelivery at least45ms after NAK; final delivered2/1 floor2/1 ackpending0 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s140_rate_limit_paces_ack_wait_redelivery_official_nats_rs_client_reference_differential()
{
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s140");
    let ports = four_ports();
    let a =
        run_official_rate_limit_ackwait_pacing_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let b =
        run_official_rate_limit_ackwait_pacing_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S140 rate-limit ack_wait pacing mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R10");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 1);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["num_ack_pending"], 0);
    eprintln!(
        "S140 rate_limit=1000bps with ack_wait50ms delays ack_wait redelivery to at least150ms from first delivery; final delivered2/1 floor2/1 ackpending0 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s141_rate_limit_update_settles_old_rate_tokens_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s141");
    let ports = four_ports();
    let a =
        run_official_rate_limit_update_settlement_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let b =
        run_official_rate_limit_update_settlement_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S141 rate-limit update settlement mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R11");
    assert_eq!(detail["delivered"]["consumer_seq"], 3);
    assert_eq!(detail["delivered"]["stream_seq"], 3);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail["num_ack_pending"], 0);
    eprintln!(
        "S141 rate_limit update4000→1000bps settles150ms at old rate and delivers second <100ms; clearing to zero preserves already scheduled old-rate wait for third (~300ms), final delivered3/3 floor3/3 ackpending0 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s142_rate_limit_increase_keeps_existing_reservation_wait_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s142");
    let ports = four_ports();
    let a = run_official_rate_limit_increase_wait_suite(&reference, ports[0], ports[1], &dir).await;
    let b = run_official_rate_limit_increase_wait_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S142 increase while waiting mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R12");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["num_ack_pending"], 0);
    eprintln!(
        "S142 rate1000→8000bps while second message already waits keeps old ~284ms reservation delay (>=180ms), final delivered2/2 floor2/2 ack0 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s143_enabling_rate_limit_from_zero_initializes_burst_then_throttles_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s143");
    let ports = four_ports();
    let a =
        run_official_rate_limit_enable_from_zero_suite(&reference, ports[0], ports[1], &dir).await;
    let b =
        run_official_rate_limit_enable_from_zero_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S143 enable from zero mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R13");
    assert_eq!(detail["delivered"]["consumer_seq"], 3);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail["num_ack_pending"], 0);
    eprintln!(
        "S143 enabling1000bps from zero initializes full70B burst: first post-enable delivers <100ms, next paced>=180ms; final delivered3/3 floor3/3 ack0 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s144_stream_max_msg_size_shrink_keeps_existing_consumer_rate_burst_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s144");
    let ports = four_ports();
    let a = run_official_rate_limit_burst_shrink_suite(&reference, ports[0], ports[1], &dir).await;
    let b = run_official_rate_limit_burst_shrink_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S144 burst shrink mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R14");
    assert_eq!(detail["delivered"]["consumer_seq"], 3);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail["num_ack_pending"], 0);
    eprintln!(
        "S144 stream max_msg_size70→50 after consumer R14 creation keeps existing limiter burst70; next message still paced>=180ms and delivered, final3/3 floor3/3 ack0 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s145_rate_limit_update_recomputes_burst_from_current_stream_max_msg_size_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s145");
    let ports = four_ports();
    let a =
        run_official_rate_limit_update_burst_recompute_suite(&reference, ports[0], ports[1], &dir)
            .await;
    let b =
        run_official_rate_limit_update_burst_recompute_suite(&candidate, ports[2], ports[3], &dir)
            .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S145 burst recompute mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R15");
    assert_eq!(detail["delivered"]["consumer_seq"], 3);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail["num_ack_pending"], 0);
    eprintln!(
        "S145 R15 created at burst70; stream max grows100; consumer rate update1000→2000 recalculates burst to100, so83B delivery succeeds instead of sticking at old70; then burst50 still delivers83B oversized message via temporary burst/debt; final3/3 floor3/3 ack0 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s146_rate_limit_update_while_waiting_preserves_reservation_then_allows_oversized_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s146");
    let ports = four_ports();
    let a =
        run_official_rate_limit_waiting_burst_change_suite(&reference, ports[0], ports[1], &dir)
            .await;
    let b =
        run_official_rate_limit_waiting_burst_change_suite(&candidate, ports[2], ports[3], &dir)
            .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S146 waiting burst change mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R16");
    assert_eq!(detail["delivered"]["consumer_seq"], 3);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail["num_ack_pending"], 0);
    eprintln!(
        "S146 reservation made at1000bps/burst70 retains old ~284ms wait when stream shrinks50 and rate updates2000bps/burst50; subsequent83B>burst50 delivered via negative debt; final3/3 floor3/3 ack0 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s147_rate_limit_nak_during_reservation_delivers_reserved_message_before_newly_due_redelivery_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s147");
    let ports = four_ports();
    let a =
        run_official_rate_limit_nak_during_reservation_suite(&reference, ports[0], ports[1], &dir)
            .await;
    let b =
        run_official_rate_limit_nak_during_reservation_suite(&candidate, ports[2], ports[3], &dir)
            .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S147 NAK during reservation mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R17");
    assert_eq!(detail["delivered"]["consumer_seq"], 3);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_pending"], 0);
    eprintln!(
        "S147 rate_limit=1000bps burst70: while b is awaiting its reservation, NAK(a) queues redelivery without preempting b; deliveries are a,b,a(redelivery); final3/2 floor3/2 ack0 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s148_rate_limit_ack_during_reservation_keeps_existing_schedule_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s148");
    let ports = four_ports();
    let a =
        run_official_rate_limit_ack_during_reservation_suite(&reference, ports[0], ports[1], &dir)
            .await;
    let b =
        run_official_rate_limit_ack_during_reservation_suite(&candidate, ports[2], ports[3], &dir)
            .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S148 ACK during reservation mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R18");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_pending"], 0);
    eprintln!(
        "S148 rate_limit=800bps burst70: ACK(a) while b holds an existing reservation neither cancels nor early-releases b; b arrives after its ~400ms schedule; final2/2 floor2/2 ack0 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s149_rate_limit_nak_reserved_higher_sequence_redelivery_precedes_later_lower_sequence_nak_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s149");
    let ports = four_ports();
    let a =
        run_official_rate_limit_nak_reserved_redelivery_suite(&reference, ports[0], ports[1], &dir)
            .await;
    let b =
        run_official_rate_limit_nak_reserved_redelivery_suite(&candidate, ports[2], ports[3], &dir)
            .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S149 reserved redelivery priority mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R19");
    assert_eq!(detail["delivered"]["consumer_seq"], 4);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 4);
    assert_eq!(detail["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_pending"], 0);
    eprintln!(
        "S149 rate_limit=4000bps burst70: after initial a,b, NAK(b) reserves b's redelivery; NAK(a) 30ms later must not jump BTree order; redeliveries are b,a; final delivered4/2 floor4/2 ack0 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s150_rate_limit_ack_during_reserved_redelivery_keeps_selected_delivery_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s150");
    let ports = four_ports();
    let a = run_official_rate_limit_ack_during_reserved_redelivery_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_rate_limit_ack_during_reserved_redelivery_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S150 ACK during reserved redelivery mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R20");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 1);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    eprintln!(
        "S150 rate_limit=1000bps burst70: NAK(a) reserves a redelivery, then ACK of original dseq1 does not cancel already-selected dseq2; dseq2 arrives after old wait, pending re-created, final ACK leaves delivered2/1 floor1/1 ack0 redelivered0 official nats.rs client reference differential: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s151_rate_limit_delete_stored_message_during_reserved_redelivery_keeps_selected_delivery_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s151");
    let ports = four_ports();
    let a = run_official_rate_limit_delete_reserved_redelivery_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_rate_limit_delete_reserved_redelivery_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S151 delete during reserved redelivery mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R21");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 1);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 0);
    assert_eq!(stream_state["bytes"], 0);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 1);
    assert!(stream_state.get("num_subjects").is_none());
    assert!(stream_state.get("num_deleted").is_none());
    eprintln!(
        "S151 rate_limit=1000bps burst70: NAK(a) reserves ~320ms redelivery, STREAM.MSG.DELETE(1) at30ms removes stored copy and pending, already-selected pmsg still arrives at old timer; final reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s152_rate_limit_delete_stored_message_during_reserved_new_delivery_keeps_selected_delivery_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s152");
    let ports = four_ports();
    let a = run_official_rate_limit_delete_reserved_new_message_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_rate_limit_delete_reserved_new_message_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S152 delete during reserved new delivery mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R22");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 25);
    assert_eq!(stream_state["first_seq"], 1);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_deleted"], 1);
    assert_eq!(stream_state["num_subjects"], 1);
    eprintln!(
        "S152 rate_limit=1000bps burst70: new b is selected into a ~320ms reservation, STREAM.MSG.DELETE(2) at30ms removes stored copy, already-selected b still arrives at old timer; final reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s153_stream_purge_terminates_pending_and_moves_ack_floor_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s153");
    let ports = four_ports();
    let a = run_official_stream_purge_clears_pending_consumer_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_stream_purge_clears_pending_consumer_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S153 stream purge pending consumer mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R23");
    assert_eq!(detail["delivered"]["consumer_seq"], 1);
    assert_eq!(detail["delivered"]["stream_seq"], 1);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail["ack_floor"]["stream_seq"], 1);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 0);
    assert_eq!(stream_state["bytes"], 0);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 1);
    assert!(stream_state.get("num_subjects").is_none());
    assert!(stream_state.get("num_deleted").is_none());
    eprintln!(
        "S153 stream.purge with push R23 pending after a delivery terminates pending, moves ack floor to delivered1/1 and last_active, leaves stream messages0 first_seq2/last_seq1; final reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s154_filtered_stream_purge_terminates_only_matching_pending_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s154");
    let ports = four_ports();
    let a = run_official_filtered_stream_purge_pending_consumer_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_filtered_stream_purge_pending_consumer_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S154 filtered stream purge pending consumer mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R24");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail["ack_floor"]["stream_seq"], 1);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 1);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 25);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_subjects"], 1);
    assert!(stream_state.get("num_deleted").is_none());
    eprintln!(
        "S154 filtered stream.purge(orders.a) with wider push R24 pending a,b terminates only pending a, preserves pending b and advances floor; final reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s155_filtered_stream_purge_matching_consumer_moves_floor_to_new_first_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s155");
    let ports = four_ports();
    let a = run_official_filter_exact_purge_pending_consumer_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_filter_exact_purge_pending_consumer_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S155 filtered stream purge exact-filter consumer mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R25");
    assert_eq!(detail["delivered"]["consumer_seq"], 1);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail["ack_floor"]["stream_seq"], 2);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 25);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_subjects"], 1);
    assert!(stream_state.get("num_deleted").is_none());
    eprintln!(
        "S155 filtered stream.purge(orders.a) with exact push R25 pending a clears pending and advances ack floor to delivered consumer1/new stream first2-1; final reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s156_max_msgs_old_eviction_terminates_evicted_pending_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s156");
    let ports = four_ports();
    let a = run_official_max_msgs_eviction_terminates_pending_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_max_msgs_eviction_terminates_pending_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S156 max_msgs eviction pending consumer mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R26");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["ack_floor"]["stream_seq"], 2);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 25);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_subjects"], 1);
    assert!(stream_state.get("num_deleted").is_none());
    eprintln!(
        "S156 max_msgs=1 discard old evicts pending orders.a when orders.b is published; consumer terminates evicted pending while remaining b survives/ACKs; final reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s157_max_bytes_old_eviction_terminates_evicted_pending_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s157");
    let ports = four_ports();
    let a = run_official_max_bytes_eviction_terminates_pending_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_max_bytes_eviction_terminates_pending_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S157 max_bytes eviction pending consumer mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R27");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["ack_floor"]["stream_seq"], 2);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 25);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_subjects"], 1);
    assert!(stream_state.get("num_deleted").is_none());
    assert_eq!(a[0]["reserved_memory"], 25);
    assert_eq!(a[0]["reserved_storage"], 0);
    eprintln!(
        "S157 max_bytes=25 discard old evicts pending orders.a when orders.b is published; consumer terminates evicted pending while remaining b survives/ACKs; jsz reserved_memory reports 25; final reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s158_ttl_expiry_terminates_pending_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s158");
    let ports = four_ports();
    let a = run_official_ttl_expiry_terminates_pending_suite(&reference, ports[0], ports[1], &dir)
        .await;
    let b = run_official_ttl_expiry_terminates_pending_suite(&candidate, ports[2], ports[3], &dir)
        .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S158 TTL expiry pending consumer mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R28");
    assert_eq!(detail["delivered"]["consumer_seq"], 1);
    assert_eq!(detail["delivered"]["stream_seq"], 1);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail["ack_floor"]["stream_seq"], 1);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 0);
    assert_eq!(stream_state["bytes"], 0);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 1);
    assert!(stream_state.get("num_subjects").is_none());
    assert!(stream_state.get("num_deleted").is_none());
    assert_eq!(a[0]["reserved_memory"], 0);
    assert_eq!(a[0]["reserved_storage"], 0);
    eprintln!(
        "S158 max_age=500ms expires pending orders.a; consumer terminates TTL-evicted pending, ack_floor1/1 with last_active, stream zero messages/first_seq2/last_seq1; final reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s159_typed_account_info_reports_reserved_memory_and_request_stats_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s159");
    let ports = four_ports();
    let a = run_official_typed_account_info_suite(&reference, ports[0], ports[1], &dir).await;
    let b = run_official_typed_account_info_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S159 typed account info mismatch: {d:#?}");
    }
    assert_eq!(a[0]["streams"], 1);
    assert_eq!(a[0]["memory"], 0);
    assert_eq!(a[0]["storage"], 0);
    assert_eq!(a[0]["reserved_memory"], 25);
    assert_eq!(a[0]["reserved_storage"], 0);
    assert_eq!(a[0]["requests_total"], 1);
    assert_eq!(a[0]["requests_errors"], 0);
    eprintln!(
        "S159 official async-nats typed query_account parses ACCOUNT.INFO and reports one memory stream, reserved_memory25, requests total1/errors0; reference/candidate match: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s160_max_msgs_per_subject_eviction_terminates_pending_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s160");
    let ports = four_ports();
    let a = run_official_max_msgs_per_subject_eviction_terminates_pending_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_max_msgs_per_subject_eviction_terminates_pending_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S160 max_msgs_per_subject eviction pending consumer mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R29");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["ack_floor"]["stream_seq"], 2);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 26);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_subjects"], 1);
    assert!(stream_state.get("num_deleted").is_none());
    assert_eq!(a[0]["memory"], 26);
    assert_eq!(a[0]["bytes"], 26);
    eprintln!(
        "S160 max_msgs_per_subject=1 evicts pending orders.a a1 when orders.a a2 is published; consumer terminates evicted pending while a2 survives/ACKs; final reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s161_rollup_subject_terminates_existing_pending_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s161");
    let ports = four_ports();
    let a =
        run_official_rollup_terminates_pending_suite(&reference, ports[0], ports[1], &dir).await;
    let b =
        run_official_rollup_terminates_pending_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S161 rollup pending consumer mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R30");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["ack_floor"]["stream_seq"], 2);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 60);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_subjects"], 1);
    assert!(stream_state.get("num_deleted").is_none());
    assert_eq!(a[0]["memory"], 60);
    assert_eq!(a[0]["bytes"], 60);
    eprintln!(
        "S161 Nats-Rollup sub on orders.a removes pending old1 while storing/delivering rolled; R30 ACKs survivor and final state matches reference: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s162_filtered_purge_with_interior_removed_pending_preserves_later_pending_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s162");
    let ports = four_ports();
    let a =
        run_official_filtered_purge_interior_pending_suite(&reference, ports[0], ports[1], &dir)
            .await;
    let b =
        run_official_filtered_purge_interior_pending_suite(&candidate, ports[2], ports[3], &dir)
            .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S162 interior filtered purge pending consumer mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R31");
    assert_eq!(detail["delivered"]["consumer_seq"], 4);
    assert_eq!(detail["delivered"]["stream_seq"], 4);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail["ack_floor"]["stream_seq"], 1);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 2);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 2);
    assert_eq!(stream_state["bytes"], 52);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 4);
    assert_eq!(stream_state["num_deleted"], 1);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["memory"], 52);
    assert_eq!(a[0]["bytes"], 52);
    eprintln!(
        "S162 four delivered pending a1,b1,a2,b2; purge filter orders.a removes interior pending a2 while retaining b1,b2; final reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s163_rollup_all_terminates_all_existing_pending_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s163");
    let ports = four_ports();
    let a =
        run_official_rollup_all_terminates_all_pending_suite(&reference, ports[0], ports[1], &dir)
            .await;
    let b =
        run_official_rollup_all_terminates_all_pending_suite(&candidate, ports[2], ports[3], &dir)
            .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S163 rollup-all pending consumer mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R32");
    assert_eq!(detail["delivered"]["consumer_seq"], 3);
    assert_eq!(detail["delivered"]["stream_seq"], 3);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail["ack_floor"]["stream_seq"], 3);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 60);
    assert_eq!(stream_state["first_seq"], 3);
    assert_eq!(stream_state["last_seq"], 3);
    assert_eq!(stream_state["num_subjects"], 1);
    assert!(stream_state.get("num_deleted").is_none());
    assert_eq!(a[0]["memory"], 60);
    assert_eq!(a[0]["bytes"], 60);
    eprintln!(
        "S163 Nats-Rollup all removes all existing olda/oldb pending while storing/delivering allnew; R32 ACKs survivor and final reference/candidate match: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s164_invalid_rollup_header_rejected_and_stream_stays_usable_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s164");
    let ports = four_ports();
    let a = run_official_invalid_rollup_rejected_suite(&reference, ports[0], ports[1], &dir).await;
    let b = run_official_invalid_rollup_rejected_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S164 invalid rollup header mismatch: {d:#?}");
    }
    assert!(
        a[0]["rejection"]
            .as_str()
            .is_some_and(|value| value.starts_with("error:"))
    );
    assert!(
        a[0]["rejection"]
            .as_str()
            .is_some_and(|value| value.contains("code: 500")
                && value.contains("ErrorCode(10111)")
                && value.contains("rollup value invalid: \\\"bogus\\\""))
    );
    assert_eq!(a[0]["jsz"]["messages"], 1);
    assert_eq!(a[0]["jsz"]["bytes"], 26);
    assert_eq!(a[0]["jsz"]["streams"], 1);
    let stream_state = &a[0]["jsz"]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 26);
    assert_eq!(stream_state["first_seq"], 1);
    assert_eq!(stream_state["last_seq"], 1);
    assert_eq!(stream_state["num_subjects"], 1);
    eprintln!(
        "S164 Nats-Rollup bogus is rejected with code500/err_code10111 description rollup value invalid, stream stores only subsequent valid ok; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s165_rollup_header_without_allow_rollup_is_not_permitted_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s165");
    let ports = four_ports();
    let a = run_official_rollup_not_permitted_suite(&reference, ports[0], ports[1], &dir).await;
    let b = run_official_rollup_not_permitted_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S165 rollup not permitted mismatch: {d:#?}");
    }
    assert!(
        a[0]["rejection"]
            .as_str()
            .is_some_and(|value| value.contains("code: 500")
                && value.contains("ErrorCode(10111)")
                && value.contains("rollup not permitted"))
    );
    assert_eq!(a[0]["jsz"]["messages"], 1);
    assert_eq!(a[0]["jsz"]["bytes"], 26);
    let stream_state = &a[0]["jsz"]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["first_seq"], 1);
    assert_eq!(stream_state["last_seq"], 1);
    assert_eq!(stream_state["num_subjects"], 1);
    eprintln!(
        "S165 Nats-Rollup sub with allow_rollup=false is rejected as code500/err_code10111 rollup not permitted and is not stored; only subsequent ok remains; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s166_stream_create_rollup_with_deny_purge_rejected_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s166");
    let ports = four_ports();
    let a =
        run_official_rollup_requires_purge_permission_suite(&reference, ports[0], ports[1], &dir)
            .await;
    let b =
        run_official_rollup_requires_purge_permission_suite(&candidate, ports[2], ports[3], &dir)
            .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S166 rollup require purge permission mismatch: {d:#?}");
    }
    assert!(
        a[0]["rejection"]
            .as_str()
            .is_some_and(|value| value.starts_with("error:"))
    );
    assert_eq!(a[0]["valid_stream"], "VALID");
    assert_eq!(a[0]["allow_rollup"], true);
    assert_eq!(a[0]["deny_purge"], false);
    eprintln!(
        "S166 create_stream allow_rollup=true deny_purge=true rejected as code500/err_code10052 roll-ups require the purge permission; subsequent valid rollup stream VALID creation succeeds; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s167_stream_update_rollup_with_deny_purge_rejected_and_old_config_kept_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s167");
    let ports = four_ports();
    let a = run_official_stream_update_rollup_deny_purge_conflict_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_stream_update_rollup_deny_purge_conflict_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S167 stream update rollup deny_purge conflict mismatch: {d:#?}");
    }
    assert!(
        a[0]["rejection"]
            .as_str()
            .is_some_and(|value| value.contains("code: 500")
                && value.contains("ErrorCode(10052)")
                && value.contains("roll-ups require the purge permission"))
    );
    assert_eq!(a[0]["allow_rollup"], true);
    assert_eq!(a[0]["deny_purge"], false);
    eprintln!(
        "S167 update_stream allow_rollup=true deny_purge=true rejected as code500/err_code10052 roll-ups require the purge permission and original stream config remains allow_rollup=true deny_purge=false; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s168_purge_keep_one_preserves_latest_pending_and_prior_floor_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s168");
    let ports = four_ports();
    let a =
        run_official_purge_keep_latest_pending_suite(&reference, ports[0], ports[1], &dir).await;
    let b =
        run_official_purge_keep_latest_pending_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S168 purge keep1 pending consumer mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R33");
    assert_eq!(detail["delivered"]["consumer_seq"], 3);
    assert_eq!(detail["delivered"]["stream_seq"], 3);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["ack_floor"]["stream_seq"], 2);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 1);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 26);
    assert_eq!(stream_state["first_seq"], 3);
    assert_eq!(stream_state["last_seq"], 3);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["memory"], 26);
    assert_eq!(a[0]["bytes"], 26);
    eprintln!(
        "S168 purge keep=1 of three delivered pending a1,b1,c1 keeps only latest c1 pending, terminates a1/b1 and advances floor; final reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s169_purge_sequence_past_end_jumps_stream_and_consumer_to_requested_sequence_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s169");
    let ports = four_ports();
    let a = run_official_purge_sequence_past_end_suite(&reference, ports[0], ports[1], &dir).await;
    let b = run_official_purge_sequence_past_end_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S169 purge sequence past end mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R34");
    assert_eq!(detail["delivered"]["consumer_seq"], 4);
    assert_eq!(detail["delivered"]["stream_seq"], 10);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 4);
    assert_eq!(detail["ack_floor"]["stream_seq"], 10);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 26);
    assert_eq!(stream_state["first_seq"], 10);
    assert_eq!(stream_state["last_seq"], 10);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["memory"], 26);
    assert_eq!(a[0]["bytes"], 26);
    eprintln!(
        "S169 purge sequence=10 past end3 removes all pending and advances next publish to sequence10; R34 redelivers d1 as stream10 and final reference/candidate state matches: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s170_discard_new_per_subject_rejects_same_subject_but_accepts_other_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s170");
    let ports = four_ports();
    let a = run_official_discard_new_per_subject_suite(&reference, ports[0], ports[1], &dir).await;
    let b = run_official_discard_new_per_subject_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S170 discard_new_per_subject mismatch: {d:#?}");
    }
    assert!(
        a[0]["rejection"]
            .as_str()
            .is_some_and(|value| value.starts_with("error:"))
    );
    assert!(
        a[0]["rejection"]
            .as_str()
            .is_some_and(|value| value.contains("code: 503")
                && value.contains("ErrorCode(10077)")
                && value.contains("maximum messages per subject exceeded"))
    );
    assert_eq!(a[0]["jsz"]["messages"], 2);
    assert_eq!(a[0]["jsz"]["bytes"], 52);
    assert_eq!(a[0]["jsz"]["streams"], 1);
    let stream_state = &a[0]["jsz"]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 2);
    assert_eq!(stream_state["bytes"], 52);
    assert_eq!(stream_state["first_seq"], 1);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_subjects"], 2);
    assert_eq!(a[0]["jsz"]["memory"], 52);
    assert_eq!(a[0]["jsz"]["bytes"], 52);
    eprintln!(
        "S170 max_msgs_per_subject=1 discard=new discard_new_per_subject=true rejects second orders.a as code503/err_code10077 maximum messages per subject exceeded, keeps a1(seq1), accepts b1(seq2); reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s171_rollup_header_does_not_bypass_global_discard_new_max_msgs_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s171");
    let ports = four_ports();
    let a = run_official_rollup_does_not_bypass_discard_new_max_msgs_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_rollup_does_not_bypass_discard_new_max_msgs_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S171 rollup under global discard-new max_msgs mismatch: {d:#?}");
    }
    assert!(
        a[0]["rejection"]
            .as_str()
            .is_some_and(|value| value.contains("code: 503")
                && value.contains("ErrorCode(10077)")
                && value.contains("maximum messages exceeded"))
    );
    assert_eq!(a[0]["jsz"]["messages"], 1);
    assert_eq!(a[0]["jsz"]["bytes"], 28);
    assert_eq!(a[0]["jsz"]["streams"], 1);
    let stream_state = &a[0]["jsz"]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 28);
    assert_eq!(stream_state["first_seq"], 1);
    assert_eq!(stream_state["last_seq"], 1);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["jsz"]["memory"], 28);
    assert_eq!(a[0]["jsz"]["bytes"], 28);
    eprintln!(
        "S171 valid Nats-Rollup sub with allow_rollup=true is still rejected as code503/err_code10077 maximum messages exceeded when global discard=new max_msgs=1 is full without per-subject replacement; old1 remains unchanged; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s172_rollup_replaces_full_same_subject_under_discard_new_per_subject_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s172");
    let ports = four_ports();
    let a = run_official_rollup_allowed_when_discard_new_per_subject_full_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_rollup_allowed_when_discard_new_per_subject_full_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S172 rollup replace full discard-new per-subject mismatch: {d:#?}");
    }
    assert_eq!(a[0]["ack_sequence"], 2);
    assert_eq!(a[0]["jsz"]["messages"], 1);
    assert_eq!(a[0]["jsz"]["bytes"], 60);
    assert_eq!(a[0]["jsz"]["streams"], 1);
    let stream_state = &a[0]["jsz"]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 60);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["jsz"]["memory"], 60);
    assert_eq!(a[0]["jsz"]["bytes"], 60);
    eprintln!(
        "S172 Nats-Rollup sub replaces full same-subject message under discard=new discard_new_per_subject=true max_msgs_per_subject=1; ack seq2 and final state match reference: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s173_max_bytes_discard_new_allows_equal_size_same_subject_replacement_and_rejects_larger_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s173");
    let ports = four_ports();
    let a = run_official_max_bytes_discard_new_subject_replacement_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_max_bytes_discard_new_subject_replacement_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S173 max_bytes discard-new per-subject replacement mismatch: {d:#?}");
    }
    assert!(
        a[0]["replacement"].as_str().is_some_and(
            |value| value.starts_with("ok: PublishAck") && value.contains("sequence: 2")
        )
    );
    assert!(
        a[0]["oversized"]
            .as_str()
            .is_some_and(|value| value.contains("code: 503")
                && value.contains("ErrorCode(10077)")
                && value.contains("maximum bytes exceeded"))
    );
    assert_eq!(a[0]["jsz"]["messages"], 1);
    assert_eq!(a[0]["jsz"]["bytes"], 28);
    assert_eq!(a[0]["jsz"]["reserved_memory"], 40);
    let stream_state = &a[0]["jsz"]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 28);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["jsz"]["memory"], 28);
    assert_eq!(a[0]["jsz"]["bytes"], 28);
    eprintln!(
        "S173 max_bytes=40 discard=new max_msgs_per_subject=1: equal-size second orders.a replaces first as seq2, larger third rejected as code503/err_code10077 maximum bytes exceeded; final messages1/bytes28/first_seq2/last_seq2/reserved_memory40; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s174_max_bytes_replacement_terminates_replaced_pending_and_ack_floor_tracks_survivor_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s174");
    let ports = four_ports();
    let a = run_official_max_bytes_discard_new_replacement_terminates_pending_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_max_bytes_discard_new_replacement_terminates_pending_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S174 max_bytes replacement pending termination mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R35");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["ack_floor"]["stream_seq"], 2);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 28);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["memory"], 28);
    assert_eq!(a[0]["bytes"], 28);
    assert_eq!(a[0]["reserved_memory"], 40);
    eprintln!(
        "S174 max_bytes discard-new same-subject replacement terminates old pending aaaa, delivers replacement bbbb as consumer2/stream2; ACK yields floor2/2 with last_active, ackpending0, stream messages1/bytes28/first_seq2/last_seq2; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s175_rollup_replaces_equal_record_size_subject_when_max_bytes_would_exceed_discard_new_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s175");
    let ports = four_ports();
    let a = run_official_rollup_replaces_at_full_bytes_discard_new_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_rollup_replaces_at_full_bytes_discard_new_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S175 rollup replacement at full bytes discard-new mismatch: {d:#?}");
    }
    assert_eq!(a[0]["ack_sequence"], 2);
    assert_eq!(a[0]["jsz"]["messages"], 1);
    assert_eq!(a[0]["jsz"]["bytes"], 60);
    assert_eq!(a[0]["jsz"]["reserved_memory"], 80);
    let stream_state = &a[0]["jsz"]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 60);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["jsz"]["memory"], 60);
    assert_eq!(a[0]["jsz"]["bytes"], 60);
    eprintln!(
        "S175 max_bytes=80 discard=new max_msgs_per_subject=1 allow_rollup=true: plain old record60B replaced by rollup header record60B as seq2 when total would exceed max_bytes; final messages1/bytes60/first_seq2/last_seq2/reserved_memory80; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s176_larger_rollup_record_rejected_when_full_subject_max_bytes_discard_new_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s176");
    let ports = four_ports();
    let a = run_official_larger_rollup_rejected_at_full_bytes_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_larger_rollup_rejected_at_full_bytes_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S176 larger rollup at full bytes discard-new mismatch: {d:#?}");
    }
    assert!(
        a[0]["rejection"]
            .as_str()
            .is_some_and(|value| value.contains("code: 503")
                && value.contains("ErrorCode(10077)")
                && value.contains("maximum bytes exceeded"))
    );
    assert_eq!(a[0]["jsz"]["messages"], 1);
    assert_eq!(a[0]["jsz"]["bytes"], 28);
    assert_eq!(a[0]["jsz"]["reserved_memory"], 40);
    let stream_state = &a[0]["jsz"]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 28);
    assert_eq!(stream_state["first_seq"], 1);
    assert_eq!(stream_state["last_seq"], 1);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["jsz"]["memory"], 28);
    assert_eq!(a[0]["jsz"]["bytes"], 28);
    eprintln!(
        "S176 max_bytes=40 discard=new max_msgs_per_subject=1 allow_rollup=true: rollup header record60B is larger than old plain record28B, so it is rejected as code503/err_code10077 maximum bytes exceeded and old1(seq1) remains messages1/bytes28; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s177_filtered_sequence_purge_removes_only_matching_pending_before_limit_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s177");
    let ports = four_ports();
    let a =
        run_official_filtered_sequence_purge_pending_suite(&reference, ports[0], ports[1], &dir)
            .await;
    let b =
        run_official_filtered_sequence_purge_pending_suite(&candidate, ports[2], ports[3], &dir)
            .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S177 filtered sequence purge pending mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R36");
    assert_eq!(detail["delivered"]["consumer_seq"], 4);
    assert_eq!(detail["delivered"]["stream_seq"], 4);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail["ack_floor"]["stream_seq"], 1);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 3);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 3);
    assert_eq!(stream_state["bytes"], 78);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 4);
    assert_eq!(stream_state["num_subjects"], 2);
    assert_eq!(a[0]["memory"], 78);
    assert_eq!(a[0]["bytes"], 78);
    eprintln!(
        "S177 purge filter orders.a sequence3 over four delivered pending removes only orders.a a1(seq1), preserves b1/a2/b2 pending; final reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s178_wildcard_filtered_purge_removes_interior_and_nonmatching_subject_pending_only_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s178");
    let ports = four_ports();
    let a = run_official_wildcard_filtered_purge_preserves_nonmatching_pending_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_wildcard_filtered_purge_preserves_nonmatching_pending_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S178 wildcard filtered purge pending mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R37");
    assert_eq!(detail["delivered"]["consumer_seq"], 3);
    assert_eq!(detail["delivered"]["stream_seq"], 3);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail["ack_floor"]["stream_seq"], 1);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 1);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 26);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 3);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(stream_state["num_deleted"], 1);
    assert_eq!(a[0]["memory"], 26);
    assert_eq!(a[0]["bytes"], 26);
    eprintln!(
        "S178 purge filter orders.* over pending orders.a a1(seq1), events.x x1(seq2), orders.b b1(seq3) deletes seq1/seq3 and preserves events.x pending; R37 delivered3/3, floor1/1 with last_active, ackpending1, stream messages1/bytes26/first_seq2/last_seq3/num_deleted1; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s179_multi_filter_consumer_wildcard_purge_clears_all_pending_and_advances_floor_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s179");
    let ports = four_ports();
    let a = run_official_multi_filter_consumer_wildcard_purge_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_multi_filter_consumer_wildcard_purge_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S179 multi-filter wildcard purge mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R38");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 4);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["ack_floor"]["stream_seq"], 4);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 26);
    assert_eq!(stream_state["first_seq"], 4);
    assert_eq!(stream_state["last_seq"], 4);
    assert_eq!(stream_state["num_subjects"], 1);
    assert!(stream_state.get("num_deleted").is_none());
    assert_eq!(a[0]["memory"], 26);
    assert_eq!(a[0]["bytes"], 26);
    eprintln!(
        "S179 multi-filter consumer orders.a+orders.b under wildcard purge orders.*: all three orders pending terminate, events.x kept at seq4; R38 delivered consumer2/stream4, floor2/4 with last_active, ackpending0; stream messages1/bytes26/first_seq4/last_seq4; reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s180_multi_filter_partial_overlap_wildcard_purge_is_wider_and_preserves_remaining_pending_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s180");
    let ports = four_ports();
    let a = run_official_multi_filter_partial_overlap_wider_purge_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_multi_filter_partial_overlap_wider_purge_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S180 multi-filter partial-overlap wider purge mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R39");
    assert_eq!(detail["delivered"]["consumer_seq"], 3);
    assert_eq!(detail["delivered"]["stream_seq"], 5);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail["ack_floor"]["stream_seq"], 3);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 2);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 2);
    assert_eq!(stream_state["bytes"], 52);
    assert_eq!(stream_state["first_seq"], 4);
    assert_eq!(stream_state["last_seq"], 5);
    assert_eq!(stream_state["num_subjects"], 2);
    assert!(stream_state.get("num_deleted").is_none());
    assert_eq!(a[0]["memory"], 52);
    assert_eq!(a[0]["bytes"], 52);
    eprintln!(
        "S180 multi-filter consumer orders.a+events.* under purge orders.* is wider: seq1 orders.a pending terminates while events.x/y remain pending; R39 delivered consumer3/stream5, floor1/3 with last_active, ackpending2; stream messages2/bytes52/first_seq4/last_seq5; reference/candidate normalized event: PASS (1 normalized event)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s181_discard_new_global_max_allows_full_subject_replacement_and_rejects_other_subject_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s181");
    let ports = four_ports();
    let a = run_official_discard_new_global_max_allows_per_subject_replacement_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_discard_new_global_max_allows_per_subject_replacement_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S181 discard-new global max per-subject replacement mismatch: {d:#?}");
    }
    assert!(
        a[0]["replacement"].as_str().is_some_and(
            |value| value.starts_with("ok: PublishAck") && value.contains("sequence: 2")
        )
    );
    assert!(
        a[0]["other_subject"]
            .as_str()
            .is_some_and(|value| value.contains("code: 503")
                && value.contains("ErrorCode(10077)")
                && value.contains("maximum messages exceeded"))
    );
    assert_eq!(a[0]["jsz"]["messages"], 1);
    assert_eq!(a[0]["jsz"]["bytes"], 26);
    let stream_state = &a[0]["jsz"]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 26);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["jsz"]["memory"], 26);
    assert_eq!(a[0]["jsz"]["bytes"], 26);
    eprintln!(
        "S181 max_msgs=1/max_msgs_per_subject=1/discard=new: full same subject orders.a a2 is accepted as seq2 replacing a1; other subject orders.b b1 is rejected as code503/err_code10077 maximum messages exceeded; final messages1/bytes26/first_seq2/last_seq2; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s182_discard_new_global_max_subject_replacement_terminates_old_pending_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s182");
    let ports = four_ports();
    let a = run_official_discard_new_global_max_subject_replacement_terminates_pending_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_discard_new_global_max_subject_replacement_terminates_pending_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S182 discard-new global max replacement pending mismatch: {d:#?}");
    }
    let detail = &a[0]["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["name"], "R40");
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["ack_floor"]["stream_seq"], 2);
    assert!(detail["ack_floor"].get("last_active").is_some());
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    let stream_state = &a[0]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 26);
    assert_eq!(stream_state["first_seq"], 2);
    assert_eq!(stream_state["last_seq"], 2);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["memory"], 26);
    assert_eq!(a[0]["bytes"], 26);
    eprintln!(
        "S182 discard=new global max=1 per-subject max=1: a2 replaces pending a1 as seq2; R40 receives a2 consumer2/stream2, ACK yields floor2/2 with last_active, ackpending0; stream messages1/bytes26/first_seq2/last_seq2; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s183_deny_purge_rejects_stream_purge_and_keeps_messages_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s183");
    let ports = four_ports();
    let a = run_official_deny_purge_rejected_suite(&reference, ports[0], ports[1], &dir).await;
    let b = run_official_deny_purge_rejected_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S183 deny_purge STREAM.PURGE mismatch: {d:#?}");
    }
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10110)")
            && value.contains("stream purge not permitted")
    }));
    assert_eq!(a[0]["jsz"]["messages"], 1);
    assert_eq!(a[0]["jsz"]["bytes"], 26);
    assert_eq!(a[0]["jsz"]["api"]["total"], 2);
    assert_eq!(a[0]["jsz"]["api"]["errors"], 1);
    assert_eq!(a[0]["jsz"]["account_details"][0]["api"]["errors"], 1);
    let stream_state = &a[0]["jsz"]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 26);
    assert_eq!(stream_state["first_seq"], 1);
    assert_eq!(stream_state["last_seq"], 1);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["jsz"]["memory"], 26);
    assert_eq!(a[0]["jsz"]["bytes"], 26);
    eprintln!(
        "S183 deny_purge=true rejects stream.purge as typed JetStream code500/ErrorCode(10110) stream purge not permitted, increments API errors to1, and keeps original a1 messages1/bytes26/first_seq1/last_seq1; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s184_deny_delete_rejects_stream_msg_delete_and_keeps_message_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s184");
    let ports = four_ports();
    let a = run_official_deny_delete_rejected_suite(&reference, ports[0], ports[1], &dir).await;
    let b = run_official_deny_delete_rejected_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S184 deny_delete STREAM.MSG.DELETE mismatch: {d:#?}");
    }
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10057)")
            && value.contains("message delete not permitted")
    }));
    assert_eq!(a[0]["jsz"]["messages"], 1);
    assert_eq!(a[0]["jsz"]["bytes"], 26);
    assert_eq!(a[0]["jsz"]["api"]["total"], 2);
    assert_eq!(a[0]["jsz"]["api"]["errors"], 1);
    assert_eq!(a[0]["jsz"]["account_details"][0]["api"]["errors"], 1);
    let stream_state = &a[0]["jsz"]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 26);
    assert_eq!(stream_state["first_seq"], 1);
    assert_eq!(stream_state["last_seq"], 1);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["jsz"]["memory"], 26);
    assert_eq!(a[0]["jsz"]["bytes"], 26);
    eprintln!(
        "S184 deny_delete=true rejects stream.delete_message(1) as typed JetStream code500/ErrorCode(10057) message delete not permitted, increments API errors to1, and keeps original a1 messages1/bytes26/first_seq1/last_seq1; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s185_sealed_stream_rejects_purge_with_sealed_error_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s185");
    let ports = four_ports();
    let a = run_official_sealed_purge_rejected_suite(&reference, ports[0], ports[1], &dir).await;
    let b = run_official_sealed_purge_rejected_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S185 sealed STREAM.PURGE mismatch: {d:#?}");
    }
    assert!(a[0]["sealed_create"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("stream configuration for create can not be sealed")
    }));
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 400")
            && value.contains("ErrorCode(10109)")
            && value.contains("invalid operation on sealed stream")
    }));
    assert_eq!(a[0]["jsz"]["api"]["total"], 4);
    assert_eq!(a[0]["jsz"]["api"]["errors"], 2);
    assert_eq!(a[0]["jsz"]["account_details"][0]["api"]["errors"], 2);
    assert_eq!(a[0]["jsz"]["streams"], 1);
    assert_eq!(a[0]["jsz"]["messages"], 0);
    assert_eq!(a[0]["jsz"]["bytes"], 0);
    let stream_state = &a[0]["jsz"]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 0);
    assert_eq!(stream_state["bytes"], 0);
    assert_eq!(stream_state["first_seq"], 0);
    assert_eq!(stream_state["last_seq"], 0);
    eprintln!(
        "S185 create sealed=true is rejected as code500/err_code10052 stream configuration for create can not be sealed; sealing via update then purge is rejected as code400/err_code10109 invalid operation on sealed stream; API errors2/total4 and empty sealed stream state match reference: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s186_sealed_stream_rejects_message_delete_and_keeps_message_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s186");
    let ports = four_ports();
    let a = run_official_sealed_delete_rejected_suite(&reference, ports[0], ports[1], &dir).await;
    let b = run_official_sealed_delete_rejected_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S186 sealed STREAM.MSG.DELETE mismatch: {d:#?}");
    }
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 400")
            && value.contains("ErrorCode(10109)")
            && value.contains("invalid operation on sealed stream")
    }));
    assert_eq!(a[0]["jsz"]["messages"], 1);
    assert_eq!(a[0]["jsz"]["bytes"], 26);
    assert_eq!(a[0]["jsz"]["api"]["total"], 3);
    assert_eq!(a[0]["jsz"]["api"]["errors"], 1);
    assert_eq!(a[0]["jsz"]["account_details"][0]["api"]["errors"], 1);
    let stream_state = &a[0]["jsz"]["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(stream_state["messages"], 1);
    assert_eq!(stream_state["bytes"], 26);
    assert_eq!(stream_state["first_seq"], 1);
    assert_eq!(stream_state["last_seq"], 1);
    assert_eq!(stream_state["num_subjects"], 1);
    assert_eq!(a[0]["jsz"]["memory"], 26);
    assert_eq!(a[0]["jsz"]["bytes"], 26);
    eprintln!(
        "S186 sealed stream rejects stream.delete_message(1) as typed JetStream code400/ErrorCode(10109) invalid operation on sealed stream, increments API errors to1 (total3), and keeps a1 messages1/bytes26/first_seq1/last_seq1; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s187_sealed_stream_update_cannot_unseal_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s187");
    let ports = four_ports();
    let a =
        run_official_sealed_update_cannot_unseal_suite(&reference, ports[0], ports[1], &dir).await;
    let b =
        run_official_sealed_update_cannot_unseal_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S187 sealed update cannot unseal mismatch: {d:#?}");
    }
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("stream configuration update can not unseal a sealed stream")
    }));
    assert_eq!(a[0]["sealed_after"], true);
    assert_eq!(a[0]["deny_delete_after"], true);
    assert_eq!(a[0]["deny_purge_after"], true);
    assert_eq!(a[0]["allow_rollup_after"], false);
    assert_eq!(a[0]["discard_after"], "New");
    assert_eq!(a[0]["max_age_after_ms"], 0);
    eprintln!(
        "S187 update sealed=true succeeds and normalizes deny_delete=true/deny_purge=true/allow_rollup=false/discard=New/max_age=0; subsequent update sealed=false is rejected as typed JetStream code500/ErrorCode(10052) stream configuration update can not unseal a sealed stream; typed info remains sealed=true; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s188_update_cannot_cancel_deny_delete_or_deny_purge_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s188");
    let ports = four_ports();
    let a =
        run_official_update_cannot_cancel_deny_flags_suite(&reference, ports[0], ports[1], &dir)
            .await;
    let b =
        run_official_update_cannot_cancel_deny_flags_suite(&candidate, ports[2], ports[3], &dir)
            .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S188 update cannot cancel deny flags mismatch: {d:#?}");
    }
    assert!(a[0]["cancel_delete"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("stream configuration update can not cancel deny message deletes")
    }));
    assert!(a[0]["cancel_purge"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("stream configuration update can not cancel deny purge")
    }));
    assert_eq!(a[0]["deny_delete_after"], true);
    assert_eq!(a[0]["deny_purge_after"], true);
    eprintln!(
        "S188 deny_delete=true and deny_purge=true cannot be cancelled by typed update: each cancel attempt is rejected as JetStream code500/ErrorCode(10052) with its upstream description; final typed flags both remain true; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s189_update_cannot_change_stream_storage_type_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s189");
    let ports = four_ports();
    let a =
        run_official_update_cannot_change_storage_suite(&reference, ports[0], ports[1], &dir).await;
    let b =
        run_official_update_cannot_change_storage_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S189 update cannot change storage type mismatch: {d:#?}");
    }
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("stream configuration update can not change storage type")
    }));
    assert_eq!(a[0]["storage_after"], "Memory");
    eprintln!(
        "S189 typed update of memory stream to file is rejected as JetStream code500/ErrorCode(10052) stream configuration update can not change storage type; typed info remains Memory; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s190_update_cannot_change_retention_to_or_from_workqueue_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s190");
    let ports = four_ports();
    let a = run_official_update_cannot_change_retention_to_workqueue_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_update_cannot_change_retention_to_workqueue_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S190 update cannot change retention to/from workqueue mismatch: {d:#?}");
    }
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains(
                "stream configuration update can not change retention policy to/from workqueue",
            )
    }));
    assert_eq!(a[0]["retention_after"], "Limits");
    eprintln!(
        "S190 typed update from Limits retention to WorkQueue is rejected as JetStream code500/ErrorCode(10052) stream configuration update can not change retention policy to/from workqueue; typed info remains Limits; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s191_update_discard_new_per_subject_requires_discard_new_policy_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s191");
    let ports = four_ports();
    let a = run_official_update_discard_new_per_subject_requires_discard_new_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_update_discard_new_per_subject_requires_discard_new_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S191 update invalid discard_new_per_subject mismatch: {d:#?}");
    }
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("discard new per subject requires discard new policy to be set")
    }));
    assert_eq!(a[0]["discard_after"], "Old");
    assert_eq!(a[0]["discard_new_per_subject_after"], false);
    assert_eq!(a[0]["max_messages_per_subject_after"], -1);
    eprintln!(
        "S191 update enabling discard_new_per_subject without discard=new (discard=Old/max_msgs_per_subject=-1) is rejected as JetStream code500/ErrorCode(10052) discard new per subject requires discard new policy to be set; typed flags remain false; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s192_create_discard_new_per_subject_requires_discard_new_policy_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s192");
    let ports = four_ports();
    let a = run_official_create_discard_new_per_subject_requires_discard_new_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_create_discard_new_per_subject_requires_discard_new_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S192 create invalid discard_new_per_subject mismatch: {d:#?}");
    }
    assert!(a[0]["invalid_create"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("discard new per subject requires discard new policy to be set")
    }));
    assert_eq!(a[0]["valid_created"], true);
    assert_eq!(a[0]["discard_after"], "New");
    assert_eq!(a[0]["discard_new_per_subject_after"], true);
    assert_eq!(a[0]["max_messages_per_subject_after"], 1);
    eprintln!(
        "S192 create memory ORDERS discard_new_per_subject=true with discard=Old/max_msgs_per_subject=-1 is rejected as JetStream code500/ErrorCode(10052) discard new per subject requires discard new policy to be set and leaves no stream; subsequent valid create discard=New/max_msgs_per_subject=1/flag=true succeeds with matching typed config; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s193_update_discard_new_per_subject_requires_positive_max_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s193");
    let ports = four_ports();
    let a = run_official_update_discard_new_per_subject_requires_positive_max_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_update_discard_new_per_subject_requires_positive_max_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S193 update nonpositive per-subject max mismatch: {d:#?}");
    }
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("discard new per subject requires max msgs per subject > 0")
    }));
    assert_eq!(a[0]["discard_after"], "Old");
    assert_eq!(a[0]["discard_new_per_subject_after"], false);
    assert_eq!(a[0]["max_messages_per_subject_after"], -1);
    eprintln!(
        "S193 update discard=New/discard_new_per_subject=true with max_msgs_per_subject=-1 is rejected as JetStream code500/ErrorCode(10052) discard new per subject requires max msgs per subject > 0; typed info remains Old/false/-1; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s194_update_cannot_disable_allow_msg_ttl_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s194");
    let ports = four_ports();
    let a = run_official_update_cannot_disable_allow_msg_ttl_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_update_cannot_disable_allow_msg_ttl_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S194 update disable allow_msg_ttl mismatch: {d:#?}");
    }
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("message TTL status can not be disabled")
    }));
    assert_eq!(a[0]["allow_message_ttl_after"], true);
    eprintln!(
        "S194 update allow_message_ttl true→false is rejected as JetStream code500/ErrorCode(10052) message TTL status can not be disabled; typed info remains true; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s195_update_cannot_change_allow_msg_counter_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s195");
    let ports = four_ports();
    let a = run_official_update_cannot_change_allow_msg_counter_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_update_cannot_change_allow_msg_counter_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S195 update allow_msg_counter change mismatch: {d:#?}");
    }
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("stream configuration update can not change message counter setting")
    }));
    assert_eq!(a[0]["allow_message_counter_after"], false);
    eprintln!(
        "S195 update allow_message_counter false→true is rejected as JetStream code500/ErrorCode(10052) stream configuration update can not change message counter setting; typed info remains false; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s196_update_cannot_disable_allow_msg_schedules_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s196");
    let ports = four_ports();
    let a = run_official_update_cannot_disable_allow_msg_schedules_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_update_cannot_disable_allow_msg_schedules_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S196 update disable allow_msg_schedules mismatch: {d:#?}");
    }
    assert_eq!(a[0]["created_allow_message_schedules"], true);
    assert_eq!(a[0]["created_allow_rollup"], true);
    assert_eq!(a[0]["created_deny_purge"], false);
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("message schedules can not be disabled")
    }));
    assert_eq!(a[0]["allow_message_schedules_after"], true);
    assert_eq!(a[0]["allow_rollup_after"], true);
    assert_eq!(a[0]["deny_purge_after"], false);
    eprintln!(
        "S196 create allow_message_schedules=true normalizes allow_rollup=true/deny_purge=false; typed update allow_message_schedules=false is rejected as JetStream code500/ErrorCode(10052) message schedules can not be disabled; typed info remains schedules=true/rollup=true/deny_purge=false; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s197_create_schedules_cannot_use_discard_new_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s197");
    let ports = four_ports();
    let a = run_official_create_schedules_cannot_use_discard_new_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_create_schedules_cannot_use_discard_new_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S197 create schedules with discard new mismatch: {d:#?}");
    }
    assert!(a[0]["invalid_create"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("message scheduling cannot use discard new")
    }));
    assert_eq!(a[0]["valid_created"], true);
    assert_eq!(a[0]["discard_after"], "Old");
    assert_eq!(a[0]["allow_message_schedules_after"], true);
    assert_eq!(a[0]["allow_rollup_after"], true);
    assert_eq!(a[0]["deny_purge_after"], false);
    eprintln!(
        "S197 create allow_message_schedules=true with discard=new is rejected as JetStream code500/ErrorCode(10052) message scheduling cannot use discard new and leaves no stream; subsequent legal schedules create with discard Old succeeds with schedules=true/rollup=true/deny_purge=false; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s198_update_cannot_disable_allow_msg_counter_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s198");
    let ports = four_ports();
    let a = run_official_update_cannot_disable_allow_msg_counter_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_update_cannot_disable_allow_msg_counter_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S198 update allow_msg_counter true→false mismatch: {d:#?}");
    }
    assert_eq!(a[0]["created_allow_message_counter"], true);
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("stream configuration update can not change message counter setting")
    }));
    assert_eq!(a[0]["allow_message_counter_after"], true);
    eprintln!(
        "S198 counter-enabled stream typed update allow_message_counter true→false is rejected as JetStream code500/ErrorCode(10052) stream configuration update can not change message counter setting; typed info remains true; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s199_update_async_persist_mode_requires_file_storage_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s199");
    let ports = four_ports();
    let a = run_official_update_async_persist_requires_file_storage_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_update_async_persist_requires_file_storage_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S199 update async persist on memory mismatch: {d:#?}");
    }
    assert_eq!(a[0]["created_persist_mode"], "None");
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("async persist mode is only supported on file storage")
    }));
    assert_eq!(a[0]["persist_mode_after"], "None");
    eprintln!(
        "S199 memory stream typed update persist_mode=Some(Async) is rejected as JetStream code500/ErrorCode(10052) async persist mode is only supported on file storage; typed info remains persist_mode=None; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s200_create_async_persist_mode_requires_file_storage_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s200");
    let ports = four_ports();
    let a = run_official_create_async_persist_requires_file_storage_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_create_async_persist_requires_file_storage_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S200 create async persist on memory mismatch: {d:#?}");
    }
    assert!(a[0]["invalid_create"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("async persist mode is only supported on file storage")
    }));
    assert_eq!(a[0]["valid_created"], true);
    assert_eq!(a[0]["persist_mode_after"], "None");
    eprintln!(
        "S200 create memory ORDERS persist_mode=Some(Async) is rejected as JetStream code500/ErrorCode(10052) async persist mode is only supported on file storage and leaves no stream; subsequent default memory create succeeds with persist_mode=None; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s201_create_discard_new_per_subject_requires_positive_max_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s201");
    let ports = four_ports();
    let a = run_official_create_discard_new_per_subject_requires_positive_max_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_create_discard_new_per_subject_requires_positive_max_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S201 create discard_new_per_subject nonpositive max mismatch: {d:#?}");
    }
    assert!(a[0]["invalid_create"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("discard new per subject requires max msgs per subject > 0")
    }));
    assert_eq!(a[0]["valid_created"], true);
    assert_eq!(a[0]["discard_after"], "New");
    assert_eq!(a[0]["discard_new_per_subject_after"], true);
    assert_eq!(a[0]["max_messages_per_subject_after"], 1);
    eprintln!(
        "S201 create memory ORDERS discard=New/discard_new_per_subject=true with max_messages_per_subject=-1 is rejected as JetStream code500/ErrorCode(10052) discard new per subject requires max msgs per subject > 0 and leaves no stream; subsequent valid create with max=1 succeeds with typed config New/true/1; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s202_update_enabling_schedules_normalizes_rollup_and_purge_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s202");
    let ports = four_ports();
    let a = run_official_update_enable_schedules_normalizes_rollup_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_update_enable_schedules_normalizes_rollup_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S202 update enabling schedules normalization mismatch: {d:#?}");
    }
    assert_eq!(a[0]["created_schedules"], false);
    assert_eq!(a[0]["created_rollup"], false);
    assert_eq!(a[0]["created_deny_purge"], false);
    assert_eq!(a[0]["update_response_schedules"], true);
    assert_eq!(a[0]["update_response_rollup"], true);
    assert_eq!(a[0]["update_response_deny_purge"], false);
    assert_eq!(a[0]["fetched_schedules"], true);
    assert_eq!(a[0]["fetched_rollup"], true);
    assert_eq!(a[0]["fetched_deny_purge"], false);
    eprintln!(
        "S202 ordinary memory stream typed update enables allow_message_schedules=true; reference and candidate update response plus fetched typed info all normalize to schedules=true/allow_rollup=true/deny_purge=false; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s203_update_enabling_schedules_rejects_discard_new_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s203");
    let ports = four_ports();
    let a = run_official_update_enable_schedules_rejects_discard_new_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_update_enable_schedules_rejects_discard_new_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S203 update schedules with discard new mismatch: {d:#?}");
    }
    assert!(a[0]["rejection"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("message scheduling cannot use discard new")
    }));
    assert_eq!(a[0]["discard_after"], "Old");
    assert_eq!(a[0]["allow_message_schedules_after"], false);
    assert_eq!(a[0]["allow_rollup_after"], false);
    assert_eq!(a[0]["deny_purge_after"], false);
    eprintln!(
        "S203 typed update enabling allow_message_schedules=true while discard=New is rejected as JetStream code500/ErrorCode(10052) message scheduling cannot use discard new; typed info remains Old/schedules=false/rollup=false/deny_purge=false; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s204_create_counter_rejects_discard_new_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s204");
    let ports = four_ports();
    let a =
        run_official_create_counter_rejects_discard_new_suite(&reference, ports[0], ports[1], &dir)
            .await;
    let b =
        run_official_create_counter_rejects_discard_new_suite(&candidate, ports[2], ports[3], &dir)
            .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S204 create counter with discard new mismatch: {d:#?}");
    }
    assert!(a[0]["invalid_create"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("counter stream cannot use discard new")
    }));
    assert_eq!(a[0]["valid_created"], true);
    assert_eq!(a[0]["discard_after"], "Old");
    assert_eq!(a[0]["allow_message_counter_after"], true);
    eprintln!(
        "S204 create memory ORDERS allow_message_counter=true/discard=New is rejected as JetStream code500/ErrorCode(10052) counter stream cannot use discard new and leaves no stream; subsequent legal counter create with discard Old succeeds with typed config Old/true; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s205_create_counter_rejects_message_ttl_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s205");
    let ports = four_ports();
    let a =
        run_official_create_counter_rejects_ttl_suite(&reference, ports[0], ports[1], &dir).await;
    let b =
        run_official_create_counter_rejects_ttl_suite(&candidate, ports[2], ports[3], &dir).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S205 create counter with TTL mismatch: {d:#?}");
    }
    assert!(a[0]["invalid_create"].as_str().is_some_and(|value| {
        value.contains("kind: JetStream(Error { code: 500")
            && value.contains("ErrorCode(10052)")
            && value.contains("counter stream cannot use message TTLs")
    }));
    assert_eq!(a[0]["valid_created"], true);
    assert_eq!(a[0]["allow_message_counter_after"], true);
    assert_eq!(a[0]["allow_message_ttl_after"], false);
    eprintln!(
        "S205 create memory ORDERS allow_message_counter=true/allow_message_ttl=true is rejected as JetStream code500/ErrorCode(10052) counter stream cannot use message TTLs and leaves no stream; subsequent legal counter create succeeds counter=true/ttl=false; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s206_create_counter_rejects_message_schedules_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s206");
    let ports = four_ports();
    let a =
        run_official_create_counter_rejects_schedules_suite(&reference, ports[0], ports[1], &dir)
            .await;
    let b =
        run_official_create_counter_rejects_schedules_suite(&candidate, ports[2], ports[3], &dir)
            .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S206 mismatch: {d:#?}");
    }
    assert!(a[0]["invalid_create"].as_str().is_some_and(|v| {
        v.contains("kind: JetStream(Error { code: 500")
            && v.contains("ErrorCode(10052)")
            && v.contains("counter stream cannot use message schedules")
    }));
    assert_eq!(a[0]["valid_created"], true);
    assert_eq!(a[0]["allow_message_counter_after"], true);
    assert_eq!(a[0]["allow_message_schedules_after"], false);
    eprintln!(
        "S206 create memory ORDERS allow_message_counter=true/allow_message_schedules=true is rejected as JetStream code500/ErrorCode(10052) counter stream cannot use message schedules and leaves no stream; subsequent legal counter create succeeds counter=true/schedules=false; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s207_create_counter_requires_limits_retention_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s207");
    let ports = four_ports();
    let a = run_official_create_counter_requires_limits_retention_suite(
        &reference, ports[0], ports[1], &dir,
    )
    .await;
    let b = run_official_create_counter_requires_limits_retention_suite(
        &candidate, ports[2], ports[3], &dir,
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(a.len(), 1);
    assert_eq!(b.len(), 1);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S207 mismatch: {d:#?}");
    }
    assert!(a[0]["invalid_create"].as_str().is_some_and(|v| {
        v.contains("kind: JetStream(Error { code: 500")
            && v.contains("ErrorCode(10052)")
            && v.contains("counter stream can only use limits retention")
    }));
    assert_eq!(a[0]["valid_created"], true);
    assert_eq!(a[0]["allow_message_counter_after"], true);
    assert_eq!(a[0]["retention_after"], "Limits");
    eprintln!(
        "S207 create memory ORDERS allow_message_counter=true/retention=Interest is rejected as JetStream code500/ErrorCode(10052) counter stream can only use limits retention and leaves no stream; subsequent limits counter create succeeds counter=true/retention=Limits; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s208_update_limits_to_interest_retention_is_allowed_official_nats_rs_client_reference_differential()
 {
    let Some((r, c)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s208");
    let p = four_ports();
    let a = run_official_update_limits_to_interest_retention_suite(&r, p[0], p[1], &dir).await;
    let b = run_official_update_limits_to_interest_retention_suite(&c, p[2], p[3], &dir).await;
    let _ = std::fs::remove_dir_all(dir);
    assert_eq!(a, b);
    assert_eq!(a[0]["updated_retention"], "Interest");
    assert_eq!(a[0]["fetched_retention"], "Interest");
    eprintln!(
        "S208 typed update Limits retention to Interest is accepted; update response and fetched retention Interest; reference/candidate configuration match: PASS. Interest retention message behavior not asserted."
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s209_create_rejects_subsecond_subject_delete_marker_ttl_official_nats_rs_client_reference_differential()
 {
    let Some((r, c)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s209");
    let p = four_ports();
    let a = run_official_create_short_subject_delete_marker_ttl_suite(&r, p[0], p[1], &dir).await;
    let b = run_official_create_short_subject_delete_marker_ttl_suite(&c, p[2], p[3], &dir).await;
    let _ = std::fs::remove_dir_all(dir);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S209 mismatch: {d:#?}");
    }
    assert!(a[0]["invalid_create"].as_str().is_some_and(|v| {
        v.contains("kind: JetStream(Error { code: 500")
            && v.contains("ErrorCode(10052)")
            && v.contains("subject delete marker TTL must be at least 1 second")
    }));
    assert_eq!(a[0]["valid_created"], true);
    assert_eq!(a[0]["marker_ttl_after"], "None");
    eprintln!(
        "S209 create memory ORDERS subject_delete_marker_ttl=500ms is rejected as JetStream code500/ErrorCode(10052) subject delete marker TTL must be at least 1 second and leaves no stream; subsequent default create succeeds with marker TTL None; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s210_valid_delete_marker_ttl_normalizes_allow_ttl_rollup_and_purge_official_nats_rs_client_reference_differential()
 {
    let Some((r, c)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s210");
    let p = four_ports();
    let a = run_official_create_valid_delete_marker_normalizes_suite(&r, p[0], p[1], &dir).await;
    let b = run_official_create_valid_delete_marker_normalizes_suite(&c, p[2], p[3], &dir).await;
    let _ = std::fs::remove_dir_all(dir);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S210 mismatch: {d:#?}");
    }
    assert_eq!(a[0]["ttl"], "Some(1s)");
    assert_eq!(a[0]["allow_ttl"], true);
    assert_eq!(a[0]["rollup"], true);
    assert_eq!(a[0]["deny_purge"], false);
    eprintln!(
        "S210 create memory ORDERS subject_delete_marker_ttl=1s succeeds and normalizes allow_message_ttl=true/allow_rollup=true/deny_purge=false; reference/candidate match: PASS. Actual marker deletion business semantics not asserted."
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s211_update_valid_delete_marker_ttl_normalizes_ttl_rollup_and_purge_official_nats_rs_client_reference_differential()
 {
    let Some((r, c)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s211");
    let p = four_ports();
    let a = run_official_update_valid_delete_marker_normalizes_suite(&r, p[0], p[1], &dir).await;
    let b = run_official_update_valid_delete_marker_normalizes_suite(&c, p[2], p[3], &dir).await;
    let _ = std::fs::remove_dir_all(dir);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S211 mismatch: {d:#?}");
    }
    for k in [
        "response_allow_ttl",
        "response_rollup",
        "fetched_allow_ttl",
        "fetched_rollup",
    ] {
        assert_eq!(a[0][k], true);
    }
    for k in ["response_deny_purge", "fetched_deny_purge"] {
        assert_eq!(a[0][k], false);
    }
    assert_eq!(a[0]["response_ttl"], "Some(1s)");
    assert_eq!(a[0]["fetched_ttl"], "Some(1s)");
    eprintln!(
        "S211 ordinary memory stream typed update subject_delete_marker_ttl=1s normalizes update response and fetched info to TTL Some(1s)/allow_message_ttl=true/allow_rollup=true/deny_purge=false; reference/candidate match: PASS. Actual marker lifecycle not asserted."
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s212_update_rejects_subsecond_subject_delete_marker_ttl_official_nats_rs_client_reference_differential()
 {
    let Some((r, c)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s212");
    let p = four_ports();
    let a = run_official_update_short_delete_marker_ttl_suite(&r, p[0], p[1], &dir).await;
    let b = run_official_update_short_delete_marker_ttl_suite(&c, p[2], p[3], &dir).await;
    let _ = std::fs::remove_dir_all(dir);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S212 mismatch: {d:#?}");
    }
    assert!(a[0]["update"].as_str().is_some_and(
        |v| v.contains("kind: JetStream(Error { code: 500")
            && v.contains("ErrorCode(10052)")
            && v.contains("subject delete marker TTL must be at least 1 second")
    ));
    assert_eq!(a[0]["ttl_after"], "None");
    for k in ["allow_ttl_after", "rollup_after", "deny_purge_after"] {
        assert_eq!(a[0][k], false);
    }
    eprintln!(
        "S212 ordinary memory stream typed update subject_delete_marker_ttl=500ms is rejected as JetStream code500/ErrorCode(10052) subject delete marker TTL must be at least 1 second; typed info remains ttl=None/allow_ttl=false/rollup=false/deny_purge=false; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s213_update_delete_marker_ttl_on_ttl_enabled_stream_is_allowed_official_nats_rs_client_reference_differential()
 {
    let Some((r, c)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s213");
    let p = four_ports();
    let a = run_official_update_marker_ttl_on_ttl_enabled_stream_suite(&r, p[0], p[1], &dir).await;
    let b = run_official_update_marker_ttl_on_ttl_enabled_stream_suite(&c, p[2], p[3], &dir).await;
    let _ = std::fs::remove_dir_all(dir);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S213 mismatch: {d:#?}");
    }
    assert_eq!(a[0]["response_ttl"], "Some(1s)");
    assert_eq!(a[0]["fetched_ttl"], "Some(1s)");
    for k in ["response_allow_ttl", "response_rollup", "fetched_allow_ttl"] {
        assert_eq!(a[0][k], true);
    }
    assert_eq!(a[0]["response_deny_purge"], false);
    eprintln!(
        "S213 TTL-enabled stream typed update adding subject_delete_marker_ttl=1s succeeds; response/fetched marker TTL Some(1s), allow_ttl=true, rollup=true, deny_purge=false; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s214_update_short_marker_ttl_on_ttl_enabled_stream_reports_marker_error_official_nats_rs_client_reference_differential()
 {
    let Some((r, c)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s214");
    let p = four_ports();
    let a =
        run_official_update_short_marker_on_ttl_enabled_stream_suite(&r, p[0], p[1], &dir).await;
    let b =
        run_official_update_short_marker_on_ttl_enabled_stream_suite(&c, p[2], p[3], &dir).await;
    let _ = std::fs::remove_dir_all(dir);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S214 mismatch: {d:#?}");
    }
    assert!(
        a[0]["update"]
            .as_str()
            .is_some_and(|v| v.contains("ErrorCode(10052)")
                && v.contains("subject delete marker TTL must be at least 1 second"))
    );
    assert_eq!(a[0]["ttl_after"], "None");
    assert_eq!(a[0]["allow_ttl_after"], true);
    assert_eq!(a[0]["rollup_after"], false);
    eprintln!(
        "S214 TTL-enabled stream typed update adding subject_delete_marker_ttl=500ms reports marker TTL must be at least 1 second (not TTL-disabled error); typed info remains ttl=None/allow_ttl=true/rollup=false; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s215_create_rejects_short_duplicate_window_official_nats_rs_client_reference_differential()
{
    let Some((r, c)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s215");
    let p = four_ports();
    let a = run_official_create_short_duplicate_window_suite(&r, p[0], p[1], &dir).await;
    let b = run_official_create_short_duplicate_window_suite(&c, p[2], p[3], &dir).await;
    let _ = std::fs::remove_dir_all(dir);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S215 mismatch: {d:#?}");
    }
    assert!(a[0]["invalid_create"].as_str().is_some_and(|v| {
        v.contains("kind: JetStream(Error { code: 500")
            && v.contains("ErrorCode(10052)")
            && v.contains("duplicates window needs to be >= 100ms")
    }));
    assert_eq!(a[0]["valid_created"], true);
    assert_eq!(a[0]["duplicate_window_after_ms"], 120000);
    eprintln!(
        "S215 create memory ORDERS duplicate_window=50ms is rejected as JetStream code500/ErrorCode(10052) duplicates window needs to be >= 100ms and leaves no stream; subsequent default create succeeds with 120000ms duplicate window; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s216_update_rejects_short_duplicate_window_official_nats_rs_client_reference_differential()
{
    let Some((r, c)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s216");
    let p = four_ports();
    let a = run_official_update_short_duplicate_window_suite(&r, p[0], p[1], &dir).await;
    let b = run_official_update_short_duplicate_window_suite(&c, p[2], p[3], &dir).await;
    let _ = std::fs::remove_dir_all(dir);
    if a[0] != b[0] {
        let mut d = Vec::new();
        json_differences(&a[0], &b[0], "", &mut d);
        panic!("S216 mismatch: {d:#?}");
    }
    assert!(a[0]["update"].as_str().is_some_and(
        |v| v.contains("kind: JetStream(Error { code: 500")
            && v.contains("ErrorCode(10052)")
            && v.contains("duplicates window needs to be >= 100ms")
    ));
    assert_eq!(a[0]["duplicate_window_after_ms"], 120000);
    eprintln!(
        "S216 ordinary memory ORDERS typed update duplicate_window=50ms is rejected as JetStream code500/ErrorCode(10052) duplicates window needs to be >= 100ms; typed info remains 120000ms; reference/candidate match: PASS"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s217_file_stream_persists_config_message_and_sequence_across_restart_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let dir = unique_workspace("official-s217");
    let ports = four_ports();
    let a = run_official_file_restart_suite(&reference, ports[0], ports[1], &dir.join("reference"))
        .await;
    let b = run_official_file_restart_suite(&candidate, ports[2], ports[3], &dir.join("candidate"))
        .await;
    let _ = std::fs::remove_dir_all(&dir);
    if a != b {
        let mut d = Vec::new();
        json_differences(&a, &b, "", &mut d);
        panic!("S217 file restart mismatch: {d:#?}");
    }
    assert_eq!(a["storage_before"], "File");
    assert_eq!(a["messages_before"], 0);
    assert_eq!(a["messages_after"], 1);
    assert_eq!(a["first_seq_after"], 1);
    assert_eq!(a["last_seq_after"], 1);
    assert_eq!(a["message_subject"], "orders.1");
    assert_eq!(a["message_sequence"], 1);
    assert_eq!(a["message_payload"], "persisted-one");
    assert_eq!(a["allow_direct_after"], true);
    eprintln!(
        "S217 typed official async-nats publishes to File storage memory-backed durable snapshot stream; after server process stop/restart with same store_dir reference and candidate recover stream config, message count/sequences/bytes and raw payload subject; PASS (single-node custom snapshot subset, not upstream file format/durability proof)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s86_pull_waiting_request_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s86");
    let ports = four_ports();
    let reference_events =
        run_official_pull_waiting_request_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_pull_waiting_request_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S86 pull waiting request normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(0)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S86 pull waiting fetch delivered on later publish and expired cleanup official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s87_pull_waiting_batch_partial_fill_and_num_waiting_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s87");
    let ports = four_ports();
    let reference_events =
        run_official_pull_waiting_batch_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_pull_waiting_batch_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 8);
    assert_eq!(candidate_events.len(), 8);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S87 waiting batch normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(0)["num_waiting"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(1)["num_waiting"], 1);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_waiting"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 2);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(3)["num_waiting"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 3);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(4)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(4)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(4)["num_waiting"], 0);
    assert_eq!(detail(4)["num_redelivered"], 0);
    assert_eq!(detail(4)["num_ack_pending"], 0);
    assert_eq!(detail(4)["num_pending"], 0);
    assert_eq!(detail(5)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(5)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(5)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(5)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(5)["num_waiting"], 1);
    assert_eq!(detail(5)["num_ack_pending"], 0);
    assert_eq!(detail(5)["num_pending"], 0);
    assert_eq!(detail(6)["delivered"]["consumer_seq"], 4);
    assert_eq!(detail(6)["delivered"]["stream_seq"], 4);
    assert_eq!(detail(6)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(6)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(6)["num_waiting"], 0);
    assert_eq!(detail(6)["num_redelivered"], 0);
    assert_eq!(detail(6)["num_ack_pending"], 1);
    assert_eq!(detail(6)["num_pending"], 0);
    assert_eq!(detail(7)["delivered"]["consumer_seq"], 4);
    assert_eq!(detail(7)["delivered"]["stream_seq"], 4);
    assert_eq!(detail(7)["ack_floor"]["consumer_seq"], 4);
    assert_eq!(detail(7)["ack_floor"]["stream_seq"], 4);
    assert_eq!(detail(7)["num_waiting"], 0);
    assert_eq!(detail(7)["num_redelivered"], 0);
    assert_eq!(detail(7)["num_ack_pending"], 0);
    assert_eq!(detail(7)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S87 pull waiting batch partial fill, num_waiting, and partial no_wait termination official nats.rs client reference differential: PASS (8 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s88_pull_max_waiting_rejection_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s88");
    let ports = four_ports();
    let reference_events =
        run_official_pull_max_waiting_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_pull_max_waiting_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S88 max_waiting normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["num_waiting"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["num_waiting"], 1);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["num_waiting"], 1);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_waiting"], 0);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S88 pull max_waiting=1 rejects second waiter and preserves first official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s89_pull_waiting_disconnect_interest_prune_official_nats_rs_client_reference_differential()
{
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s89");
    let ports = four_ports();
    let reference_events =
        run_official_pull_waiting_disconnect_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let candidate_events =
        run_official_pull_waiting_disconnect_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S89 waiting disconnect normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_waiting"], 0);
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_waiting"], 1);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(
        reference_events[0]["api"],
        json!({"total":2,"errors":0,"level":5})
    );
    for event in &reference_events[1..] {
        assert_eq!(event["api"], json!({"total":4,"errors":0,"level":5}));
    }
    eprintln!(
        "S89 pull waiting client disconnect prunes orphan waiter official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s90_pull_idle_heartbeat_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s90");
    let ports = four_ports();
    let reference_events =
        run_official_pull_heartbeat_suite(&reference, ports[0], ports[1], &store_dir).await;
    let candidate_events =
        run_official_pull_heartbeat_suite(&candidate, ports[2], ports[3], &store_dir).await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 3);
    assert_eq!(candidate_events.len(), 3);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S90 idle heartbeat normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_waiting"], 0);
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_waiting"], 1);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_waiting"], 0);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S90 pull idle heartbeat keeps waiting batch alive beyond missed-heartbeat deadline official nats.rs client reference differential: PASS (3 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s91_pull_max_waiting_heartbeat_suppresses_409_official_nats_rs_client_reference_differential()
 {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s91");
    let ports = four_ports();
    let reference_events =
        run_official_pull_max_waiting_heartbeat_suite(&reference, ports[0], ports[1], &store_dir)
            .await;
    let candidate_events =
        run_official_pull_max_waiting_heartbeat_suite(&candidate, ports[2], ports[3], &store_dir)
            .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 4);
    assert_eq!(candidate_events.len(), 4);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S91 max_waiting heartbeat normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_waiting"], 0);
    assert_eq!(detail(0)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(0)["num_pending"], 0);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["num_waiting"], 1);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(1)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(1)["num_pending"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 0);
    assert_eq!(detail(2)["num_waiting"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_waiting"], 0);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S91 pull max_waiting overflow with heartbeat suppresses immediate 409 and leaves client pending official nats.rs client reference differential: PASS (4 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s62_max_ack_pending_two_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s62");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, true,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, true,
        false, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 8);
    assert_eq!(candidate_events.len(), 8);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S62 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 3);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["num_ack_pending"], 2);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(2)["num_ack_pending"], 2);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    assert_eq!(detail(3)["num_pending"], 1);
    assert_eq!(detail(4)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(4)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(4)["num_ack_pending"], 2);
    assert_eq!(detail(4)["num_pending"], 0);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(5)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(5)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(5)["num_ack_pending"], 1);
    assert_eq!(detail(6)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(6)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(6)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S62 max_ack_pending two multi-slot official nats.rs client reference differential: PASS (8 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s63_max_ack_pending_two_redelivery_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s63");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        true, false, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        true, false, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 6);
    assert_eq!(candidate_events.len(), 6);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S63 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 3);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["num_ack_pending"], 2);
    assert_eq!(detail(1)["num_pending"], 1);
    eprintln!(
        "S63 max_ack_pending two redelivery mixed official nats.rs client reference differential: PASS (6 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s64_max_ack_pending_refill_batch_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s64");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, true, false, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, true, false, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 7);
    assert_eq!(candidate_events.len(), 7);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S64 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 3);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["num_ack_pending"], 2);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(2)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(2)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 4);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(3)["num_redelivered"], 1);
    assert_eq!(detail(3)["num_ack_pending"], 2);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 0);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 0);
    assert_eq!(detail(4)["num_ack_pending"], 1);
    // ACKing third leaves the redelivered hello pending, so it still counts.
    assert_eq!(detail(4)["num_redelivered"], 1);
    assert_eq!(detail(5)["ack_floor"]["consumer_seq"], 4);
    assert_eq!(detail(5)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(5)["num_ack_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S64 max_ack_pending refill batch official nats.rs client reference differential: PASS (7 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s65_max_deliver_one_max_ack_one_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s65");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, true, false, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, true, false, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 5);
    assert_eq!(candidate_events.len(), 5);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S65 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S65 max_deliver=1 max_ack_pending=1 interplay official nats.rs client reference differential: PASS (5 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s66_two_exhausted_release_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s66");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, true, false, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, true, false, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 5);
    assert_eq!(candidate_events.len(), 5);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S66 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 3);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["num_ack_pending"], 2);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(2)["num_redelivered"], 0);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(2)["num_pending"], 0);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S66 two exhausted max_deliver=1 release max_ack_pending=2 slots official nats.rs client reference differential: PASS (5 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s67_two_redelivered_then_exhausted_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s67");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, true, false, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, true, false, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 6);
    assert_eq!(candidate_events.len(), 6);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S67 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 3);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 2);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 4);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(2)["num_redelivered"], 2);
    assert_eq!(detail(2)["num_ack_pending"], 2);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 5);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 3);
    assert_eq!(detail(3)["num_redelivered"], 2);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 5);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 3);
    assert_eq!(detail(4)["num_redelivered"], 2);
    assert_eq!(detail(4)["num_ack_pending"], 0);
    assert_eq!(detail(4)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S67 two redelivered then exhausted release slots official nats.rs client reference differential: PASS (6 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s68_max_deliver_two_max_ack_one_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s68");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, true, false, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, true, false, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 6);
    assert_eq!(candidate_events.len(), 6);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S68 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(3)["num_redelivered"], 1);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    assert_eq!(detail(3)["num_pending"], 0);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(4)["num_ack_pending"], 0);
    assert_eq!(detail(4)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S68 max_deliver=2 max_ack_pending=1 slot release official nats.rs client reference differential: PASS (6 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s69_max_deliver_zero_max_ack_one_official_nats_rs_client_reference_differential() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s69");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, true, false,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, true, false,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 5);
    assert_eq!(candidate_events.len(), 5);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S69 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(1)["num_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(2)["num_pending"], 1);
    assert_eq!(detail(3)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(3)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_redelivered"], 0);
    assert_eq!(detail(3)["num_ack_pending"], 0);
    assert_eq!(detail(3)["num_pending"], 1);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S69 max_deliver=0 max_ack_pending=1 interplay official nats.rs client reference differential: PASS (5 normalized events)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s70_max_deliver_zero_max_ack_one_repeated_official_nats_rs_client_reference_differential()
{
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("official-s70");
    let ports = four_ports();
    let reference_events = run_official_suite(
        &reference, ports[0], ports[1], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, true,
    )
    .await;
    let candidate_events = run_official_suite(
        &candidate, ports[2], ports[3], &store_dir, false, false, false, false, false, false,
        false, false, false, false, false, false, false, false, false, false, false, false, false,
        false, false, false, false, false, false, false, true,
    )
    .await;
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 6);
    assert_eq!(candidate_events.len(), 6);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        if candidate_event != reference_event {
            let mut differences = Vec::new();
            json_differences(reference_event, candidate_event, "", &mut differences);
            panic!(
                "official nats.rs S70 normalized event {index} differs from nats-server v2.15.4: {differences:#?}"
            );
        }
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(0)["num_pending"], 2);
    assert_eq!(detail(0)["num_ack_pending"], 0);
    assert_eq!(detail(1)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(1)["num_redelivered"], 0);
    assert_eq!(detail(1)["num_ack_pending"], 1);
    assert_eq!(detail(2)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(2)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(2)["num_redelivered"], 1);
    assert_eq!(detail(2)["num_ack_pending"], 1);
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_redelivered"], 1);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    assert_eq!(detail(4)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(4)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(4)["num_redelivered"], 0);
    assert_eq!(detail(4)["num_ack_pending"], 0);
    assert_eq!(detail(4)["num_pending"], 1);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!(
        "S70 repeated redelivery with max_deliver=0 unlimited and max_ack_pending=1 official nats.rs client reference differential: PASS (6 normalized events)"
    );
}

#[test]
fn s43_consumer_detail_reference_differential_in_rust() {
    let Some((reference, candidate)) = reference_and_candidate() else {
        return;
    };
    let store_dir = unique_workspace("s43");
    let ports = four_ports();
    let reference_events = run_s43_suite(&reference, ports[0], ports[1], &store_dir);
    let candidate_events = run_s43_suite(&candidate, ports[2], ports[3], &store_dir);
    let _ = std::fs::remove_dir_all(&store_dir);
    assert_eq!(reference_events.len(), 12);
    assert_eq!(candidate_events.len(), 12);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        assert_eq!(
            candidate_event, reference_event,
            "S43 normalized event {index} differs from nats-server v2.15.4"
        );
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(
        detail(0)["delivered"],
        json!({"consumer_seq":0,"stream_seq":0})
    );
    assert_eq!(detail(0)["num_pending"], 2);
    assert!(detail(0).get("config").is_none());
    assert_eq!(
        detail(1)["config"]["metadata"],
        json!({"_nats.req.level":"0"})
    );
    assert_eq!(detail(5)["delivered"]["consumer_seq"], 1);
    assert_eq!(detail(5)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(5)["num_ack_pending"], 1);
    assert_eq!(detail(5)["num_pending"], 1);
    assert_eq!(detail(6)["ack_floor"]["consumer_seq"], 1);
    assert_eq!(detail(6)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(6)["num_ack_pending"], 0);
    assert_eq!(detail(8)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(8)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(8)["num_ack_pending"], 1);
    assert_eq!(detail(8)["num_pending"], 0);
    assert_eq!(detail(9)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(9)["ack_floor"]["stream_seq"], 2);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!("S43 rust reference differential: PASS (12 normalized events)");
}

#[test]
fn s44_nak_redelivery_reference_differential_in_rust() {
    let Ok(reference) = std::env::var("NATS_RS_REFERENCE_BIN") else {
        eprintln!("skip Rust reference differential: NATS_RS_REFERENCE_BIN is not set");
        return;
    };
    let Ok(candidate) = std::env::var("NATS_RS_CANDIDATE_BIN") else {
        eprintln!("skip Rust reference differential: NATS_RS_CANDIDATE_BIN is not set");
        return;
    };
    let reference = PathBuf::from(reference);
    let candidate = PathBuf::from(candidate);
    assert!(
        reference.is_file(),
        "reference binary missing: {}",
        reference.display()
    );
    assert!(
        candidate.is_file(),
        "candidate binary missing: {}",
        candidate.display()
    );

    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let store_dir = std::env::temp_dir().join(format!(
        "nats-rs-rust-reference-diff-{}-{unique}",
        std::process::id()
    ));
    let mut ports = Vec::new();
    while ports.len() < 4 {
        let port = free_port();
        if !ports.contains(&port) {
            ports.push(port);
        }
    }
    let reference_events = run_suite(&reference, ports[0], ports[1], &store_dir);
    let candidate_events = run_suite(&candidate, ports[2], ports[3], &store_dir);
    let _ = std::fs::remove_dir_all(&store_dir);

    assert_eq!(reference_events.len(), 10);
    assert_eq!(candidate_events.len(), 10);
    for (index, (reference_event, candidate_event)) in reference_events
        .iter()
        .zip(candidate_events.iter())
        .enumerate()
    {
        assert_eq!(
            candidate_event, reference_event,
            "normalized event {index} differs from nats-server v2.15.4"
        );
    }
    let detail = |index: usize| -> &Value {
        &reference_events[index]["account_details"][0]["stream_detail"][0]["consumer_detail"][0]
    };
    assert_eq!(detail(3)["delivered"]["consumer_seq"], 2);
    assert_eq!(detail(3)["delivered"]["stream_seq"], 1);
    assert_eq!(detail(3)["num_redelivered"], 1);
    assert_eq!(detail(3)["num_ack_pending"], 1);
    assert_eq!(detail(3)["num_pending"], 1);
    assert_eq!(detail(5)["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail(5)["ack_floor"]["stream_seq"], 1);
    assert_eq!(detail(5)["num_redelivered"], 0);
    assert_eq!(detail(5)["num_ack_pending"], 0);
    assert_eq!(detail(5)["num_pending"], 1);
    assert_eq!(detail(7)["delivered"]["consumer_seq"], 3);
    assert_eq!(detail(7)["delivered"]["stream_seq"], 2);
    assert_eq!(detail(7)["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail(7)["ack_floor"]["stream_seq"], 2);
    assert_eq!(detail(7)["num_pending"], 0);
    for event in &reference_events {
        assert_eq!(event["api"], json!({"total":2,"errors":0,"level":5}));
    }
    eprintln!("S44 rust reference differential: PASS (10 normalized events)");
}
