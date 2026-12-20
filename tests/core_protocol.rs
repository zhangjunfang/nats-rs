mod common;

use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use common::{Client, Frame, TestServer, connect_quiet};
use nats_rs::{ServerConfig, is_valid_subject};
use serde_json::json;

const SHORT: Duration = Duration::from_millis(120);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initial_info_advertises_target_protocol() {
    let server = TestServer::start().await;
    let (_client, info) = Client::connect_and_read_info(server.addr()).await;

    assert_eq!(info["server_name"], "nats-rs-test");
    assert_eq!(info["version"], "2.15.4");
    assert_eq!(info["proto"], 1);
    assert_eq!(info["host"], "127.0.0.1");
    assert_eq!(info["port"], server.addr().port());
    assert_eq!(info["headers"], true);
    assert_eq!(info["max_payload"], 1_048_576);
    assert_eq!(info["client_ip"], "127.0.0.1");
    assert!(info["client_id"].is_u64());
    let server_id = info["server_id"].as_str().unwrap();
    assert_eq!(server_id.len(), 56);
    assert!(server_id.starts_with('N'));
    assert_eq!(info.get("connect_info"), None);
    assert_eq!(info.get("auth_required"), None);
    assert_eq!(info.get("tls_required"), None);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connect_defaults_and_protocol_one_first_pong_connect_info() {
    let server = TestServer::start().await;
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;

    // Empty CONNECT keeps upstream defaultOpts: verbose/pedantic/echo all true.
    // protocol defaults to 0, so PING gets PONG without async connect INFO.
    client
        .send_text("CONNECT {}\r\nSUB foo 1\r\nPING\r\nPING\r\n")
        .await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Pong);
    assert_eq!(client.read_frame().await, Frame::Pong);
    assert!(client.expect_silence(SHORT).await);

    // Default echo:true and verbose:true.
    client.send(b"PUB foo 3\r\nabc\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(
        client.read_frame().await,
        Frame::Msg {
            subject: "foo".into(),
            sid: "1".into(),
            reply: None,
            payload: b"abc".to_vec(),
        }
    );

    // With protocol:1, the first PING after CONNECT yields PONG followed by
    // async INFO carrying connect_info/remote_account; later PINGs do not.
    let (mut proto_one, _) = Client::connect_and_read_info(server.addr()).await;
    proto_one
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"protocol\":1}\r\nPING\r\nPING\r\n",
        )
        .await;
    assert_eq!(proto_one.read_frame().await, Frame::Pong);
    match proto_one.read_frame().await {
        Frame::Info(info) => {
            assert_eq!(info["connect_info"], true);
            assert_eq!(info["remote_account"], "$G");
            assert_eq!(info["server_name"], "nats-rs-test");
        }
        other => panic!("expected async connect INFO, got {other:?}"),
    }
    assert_eq!(proto_one.read_frame().await, Frame::Pong);
    assert!(proto_one.expect_silence(SHORT).await);

    // The first post-CONNECT PING consumes firstPongSent even when protocol
    // was 0. A second CONNECT that enables protocol:1 must not cause the
    // async INFO to appear later.
    let (mut late_proto, _) = Client::connect_and_read_info(server.addr()).await;
    late_proto.send_text("CONNECT {}\r\nPING\r\n").await;
    assert_eq!(late_proto.read_frame().await, Frame::Ok);
    assert_eq!(late_proto.read_frame().await, Frame::Pong);
    late_proto
        .send_text("CONNECT {\"protocol\":1,\"verbose\":false}\r\nPING\r\n")
        .await;
    assert_eq!(late_proto.read_frame().await, Frame::Pong);
    assert!(late_proto.expect_silence(SHORT).await);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wildcard_routing_delivers_exact_and_matching_filters() {
    let server = TestServer::start().await;
    let (mut publisher, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut publisher, "").await;
    let (mut subscriber, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut subscriber, "").await;

    subscriber
        .send_text(
            "SUB foo.bar exact\r\nSUB foo.* one\r\nSUB foo.> rest\r\nSUB *.bar suffix\r\nSUB other nope\r\n",
        )
        .await;
    subscriber.barrier().await;
    publisher.send(b"PUB foo.bar _INBOX.r 3\r\nabc\r\n").await;

    let mut frames = subscriber
        .collect_frames(SHORT, Duration::from_secs(1))
        .await;
    assert_eq!(frames.len(), 4);
    frames.sort_by_key(|frame| match frame {
        Frame::Msg { sid, .. } => sid.clone(),
        _ => panic!("expected only MSG frames"),
    });
    let expected = [
        ("exact", "foo.bar"),
        ("one", "foo.bar"),
        ("rest", "foo.bar"),
        ("suffix", "foo.bar"),
    ];
    for (frame, (sid, subject)) in frames.iter().zip(expected) {
        assert_eq!(
            frame,
            &Frame::Msg {
                subject: subject.into(),
                sid: sid.into(),
                reply: Some("_INBOX.r".into()),
                payload: b"abc".to_vec(),
            }
        );
    }

    publisher.send(b"PUB foo.bar.baz 1\r\nx\r\n").await;
    assert_eq!(
        subscriber.read_frame().await,
        Frame::Msg {
            subject: "foo.bar.baz".into(),
            sid: "rest".into(),
            reply: None,
            payload: vec![b'x'],
        }
    );
    assert!(subscriber.expect_silence(SHORT).await);

    // `foo.>` requires at least one token after `foo`.
    publisher.send(b"PUB foo 1\r\nx\r\n").await;
    assert!(subscriber.expect_silence(SHORT).await);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_groups_deliver_exactly_once_and_merge_matching_filters() {
    let server = TestServer::start().await;
    let (mut publisher, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut publisher, "").await;
    let (mut worker_a, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut worker_a, "").await;
    let (mut worker_b, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut worker_b, "").await;
    let (mut other_group, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut other_group, "").await;

    worker_a
        .send_text("SUB jobs.* workers a1\r\nSUB jobs.run workers a2\r\n")
        .await;
    worker_b.send_text("SUB jobs.run workers b1\r\n").await;
    other_group.send_text("SUB jobs.run other o1\r\n").await;
    // Duplicate subscription with an already-used sid must not create interest.
    worker_b.send_text("SUB unrelated workers b1\r\n").await;
    worker_a.barrier().await;
    worker_b.barrier().await;
    other_group.barrier().await;

    let mut expected_payloads = Vec::new();
    for sequence in 0..60u32 {
        let payload = format!("job-{sequence:02}");
        expected_payloads.push(payload.clone());
        publisher
            .send(format!("PUB jobs.run {}\r\n{}\r\n", payload.len(), payload).as_bytes())
            .await;
        // Keep the queue from growing without bound while 60 messages flow.
        if sequence % 15 == 14 {
            tokio::task::yield_now().await;
        }
    }

    let frames_a = worker_a.collect_frames(SHORT, Duration::from_secs(2)).await;
    let frames_b = worker_b.collect_frames(SHORT, Duration::from_secs(2)).await;
    let frames_o = other_group
        .collect_frames(SHORT, Duration::from_secs(2))
        .await;
    let mut workers = Vec::new();
    for frame in frames_a.into_iter().chain(frames_b) {
        match frame {
            Frame::Msg { sid, payload, .. } => {
                assert!(sid == "a1" || sid == "a2" || sid == "b1");
                workers.push(String::from_utf8(payload).unwrap());
            }
            other => panic!("unexpected worker frame {other:?}"),
        }
    }
    workers.sort();
    expected_payloads.sort();
    assert_eq!(
        workers, expected_payloads,
        "each job delivered exactly once"
    );

    let other_payloads: Vec<String> = frames_o
        .into_iter()
        .map(|frame| match frame {
            Frame::Msg { payload, .. } => String::from_utf8(payload).unwrap(),
            other => panic!("unexpected other-group frame {other:?}"),
        })
        .collect();
    assert_eq!(other_payloads.len(), 60);
    assert_eq!(
        other_payloads,
        (0..60u32)
            .map(|n| format!("job-{n:02}"))
            .collect::<Vec<_>>()
    );

    // The duplicate sid was ignored, so b1 still only covers jobs.run and
    // nobody subscribes to `unrelated`.
    publisher.send(b"PUB unrelated 1\r\nx\r\n").await;
    assert!(worker_a.expect_silence(SHORT).await);
    assert!(worker_b.expect_silence(SHORT).await);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn headers_forward_strip_and_no_responders() {
    let server = TestServer::start().await;
    let (mut header_sender, _) = Client::connect_and_read_info(server.addr()).await;
    header_sender
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"no_responders\":true,\"protocol\":1}\r\nSUB foo 1\r\nSUB _INBOX.r 9\r\n",
        )
        .await;
    let (mut header_peer, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut header_peer, "").await;
    header_peer.send_text("SUB foo 2\r\n").await;
    let (mut legacy_peer, _) = Client::connect_and_read_info(server.addr()).await;
    legacy_peer
        .send_text("CONNECT {\"verbose\":false,\"pedantic\":false,\"protocol\":1}\r\nSUB foo 3\r\n")
        .await;
    let _ = header_sender.barrier().await;
    let _ = header_peer.barrier().await;
    let _ = legacy_peer.barrier().await;

    let header = b"NATS/1.0\r\nX-Test: yes\r\n\r\n";
    let mut valid = format!(
        "HPUB foo _INBOX.x {} {}\r\n",
        header.len(),
        header.len() + 3
    )
    .into_bytes();
    valid.extend_from_slice(header);
    valid.extend_from_slice(b"xyz\r\n");
    header_sender.send(&valid).await;

    let sender_frame = header_sender.read_frame().await;
    assert_eq!(
        sender_frame,
        Frame::Hmsg {
            subject: "foo".into(),
            sid: "1".into(),
            reply: Some("_INBOX.x".into()),
            headers: header.to_vec(),
            payload: b"xyz".to_vec(),
        }
    );
    assert_eq!(
        header_peer.read_frame().await,
        Frame::Hmsg {
            subject: "foo".into(),
            sid: "2".into(),
            reply: Some("_INBOX.x".into()),
            headers: header.to_vec(),
            payload: b"xyz".to_vec(),
        }
    );
    assert_eq!(
        legacy_peer.read_frame().await,
        Frame::Msg {
            subject: "foo".into(),
            sid: "3".into(),
            reply: Some("_INBOX.x".into()),
            payload: b"xyz".to_vec(),
        }
    );

    // No interest for "missing": the only responder token is sender's own
    // inbox subscription, and upstream emits a 503 HMSG on it.
    header_sender
        .send(b"PUB missing _INBOX.r 3\r\nabc\r\n")
        .await;
    let status_header = b"NATS/1.0 503\r\nNats-Subject: missing\r\n\r\n";
    assert_eq!(
        header_sender.read_frame().await,
        Frame::Hmsg {
            subject: "_INBOX.r".into(),
            sid: "9".into(),
            reply: None,
            headers: status_header.to_vec(),
            payload: Vec::new(),
        }
    );

    // Without a local normal subscription matching the reply, no 503 is sent.
    header_sender
        .send(b"PUB missing _INBOX.absent 3\r\nabc\r\n")
        .await;
    assert!(header_sender.expect_silence(SHORT).await);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unsubscribe_immediate_and_auto_unsubscribe_limits() {
    let server = TestServer::start().await;
    let (mut publisher, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut publisher, "").await;
    let (mut subscriber, _) = Client::connect_and_read_info(server.addr()).await;
    subscriber
        .send_text("CONNECT {\"verbose\":true,\"pedantic\":false,\"headers\":true}\r\nSUB foo a\r\nUNSUB a 2\r\n")
        .await;
    assert_eq!(subscriber.read_frame().await, Frame::Ok);
    assert_eq!(subscriber.read_frame().await, Frame::Ok);
    assert_eq!(subscriber.read_frame().await, Frame::Ok);
    assert!(subscriber.expect_silence(SHORT).await);

    for payload in [b"0".as_slice(), b"1", b"2"] {
        let mut frame = format!("PUB foo {}\r\n", payload.len()).into_bytes();
        frame.extend_from_slice(payload);
        frame.extend_from_slice(b"\r\n");
        publisher.send(&frame).await;
    }
    let delivered = subscriber
        .collect_frames(SHORT, Duration::from_secs(1))
        .await;
    assert_eq!(delivered.len(), 2);
    assert!(
        delivered
            .iter()
            .all(|frame| matches!(frame, Frame::Msg { sid, .. } if sid == "a"))
    );

    // Immediate unsubscribe and unknown sids still produce +OK under verbose.
    subscriber
        .send_text("SUB foo b\r\nUNSUB b\r\nUNSUB unknown\r\n")
        .await;
    assert_eq!(subscriber.read_frame().await, Frame::Ok);
    assert_eq!(subscriber.read_frame().await, Frame::Ok);
    assert_eq!(subscriber.read_frame().await, Frame::Ok);
    publisher.send(b"PUB foo 1\r\nx\r\n").await;
    assert!(subscriber.expect_silence(SHORT).await);

    // UNSUB sid 0 removes immediately; a later delivery must not arrive.
    subscriber.send_text("SUB bar c\r\nUNSUB c 0\r\n").await;
    assert_eq!(subscriber.read_frame().await, Frame::Ok);
    assert_eq!(subscriber.read_frame().await, Frame::Ok);
    publisher.send(b"PUB bar 1\r\nx\r\n").await;
    assert!(subscriber.expect_silence(SHORT).await);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn echo_false_skips_sender_for_plain_and_queue_delivery() {
    let server = TestServer::start().await;
    let (mut sender, _) = Client::connect_and_read_info(server.addr()).await;
    sender
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"no_responders\":true,\"echo\":false,\"protocol\":1}\r\nSUB foo own\r\nSUB _INBOX.r reply\r\nSUB jobs workers q-own\r\n",
        )
        .await;
    let (mut peer, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut peer, "").await;
    peer.send_text("SUB foo plain\r\nSUB jobs workers q-peer\r\n")
        .await;
    let _ = sender.barrier().await;
    peer.barrier().await;

    sender.send(b"PUB foo 1\r\nx\r\n").await;
    assert_eq!(
        peer.read_frame().await,
        Frame::Msg {
            subject: "foo".into(),
            sid: "plain".into(),
            reply: None,
            payload: vec![b'x'],
        }
    );
    assert!(sender.expect_silence(SHORT).await);

    // The only worker candidates include the sender. Even if it is selected
    // first, echo suppression makes delivery fall through to the peer.
    for _ in 0..8 {
        sender.send(b"PUB jobs 1\r\ny\r\n").await;
        let frame = peer.read_frame().await;
        match frame {
            Frame::Msg { sid, payload, .. } => {
                assert_eq!(sid, "q-peer");
                assert_eq!(payload, b"y");
            }
            other => panic!("expected queue delivery to peer, got {other:?}"),
        }
        assert!(sender.expect_silence(Duration::from_millis(20)).await);
    }

    // Self-suppressed publish still yields no_responders on sender's own
    // normal subscription covering the reply.
    sender.send(b"PUB absent _INBOX.r 0\r\n\r\n").await;
    assert_eq!(
        sender.read_frame().await,
        Frame::Hmsg {
            subject: "_INBOX.r".into(),
            sid: "reply".into(),
            reply: None,
            headers: b"NATS/1.0 503\r\nNats-Subject: absent\r\n\r\n".to_vec(),
            payload: Vec::new(),
        }
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_subscription_and_pedantic_publish_errors_keep_connection_open() {
    let server = TestServer::start().await;
    let (mut watcher, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut watcher, "").await;
    watcher.send_text("SUB > all\r\n").await;
    watcher.barrier().await;
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":true,\"pedantic\":true,\"headers\":true}\r\nSUB foo..bar 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(
        client.read_frame().await,
        Frame::Error("Invalid Subject".into())
    );
    assert_eq!(client.read_frame().await, Frame::Pong);

    // The error precedes payload consumption; +OK is emitted after the full
    // publication is processed, exactly like processPub/processInboundMsg.
    client.send(b"PUB foo..bar 3\r\nabc\r\nPING\r\n").await;
    assert_eq!(
        client.read_frame().await,
        Frame::Error("Invalid Publish Subject".into())
    );
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Pong);
    assert!(watcher.expect_silence(SHORT).await);

    // Non-pedantic mode accepts the grammar check but the sublist still
    // produces no match for empty tokens.
    let (mut nonpedantic, _) = Client::connect_and_read_info(server.addr()).await;
    nonpedantic
        .send_text("CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\nSUB > everything\r\n")
        .await;
    nonpedantic.barrier().await;
    nonpedantic.send(b"PUB foo..bar 3\r\nabc\r\nPING\r\n").await;
    assert_eq!(nonpedantic.read_frame().await, Frame::Pong);
    assert!(nonpedantic.expect_silence(SHORT).await);

    // A valid publication still reaches both watchers.
    client.send(b"PUB foo.bar 2\r\nok\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert!(client.expect_silence(SHORT).await);
    let frame = watcher.read_frame().await;
    assert!(
        matches!(frame, Frame::Msg { subject, payload, .. } if subject == "foo.bar" && payload == b"ok")
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_sid_is_ignored_and_second_connect_clears_subscriptions() {
    let server = TestServer::start().await;
    let (mut publisher, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut publisher, "").await;
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text("CONNECT {\"verbose\":true,\"pedantic\":false,\"headers\":true,\"echo\":true}\r\nSUB foo 1\r\nSUB bar 1\r\n")
        .await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Ok);

    publisher.send(b"PUB bar 1\r\na\r\n").await;
    assert!(client.expect_silence(SHORT).await);
    publisher.send(b"PUB foo 1\r\nb\r\n").await;
    assert!(matches!(
        client.read_frame().await,
        Frame::Msg { subject, payload, .. } if subject == "foo" && payload == b"b"
    ));

    // Second CONNECT updates options incrementally and drops old interest.
    client.send_text("CONNECT {\"verbose\":false}\r\n").await;
    assert!(client.expect_silence(SHORT).await);
    publisher.send(b"PUB foo 1\r\nc\r\n").await;
    assert!(client.expect_silence(SHORT).await);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn max_payload_error_is_flushed_before_close() {
    let server = TestServer::with_config(ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        max_payload: 8,
        ..ServerConfig::default()
    })
    .await;
    let (mut client, info) = Client::connect_and_read_info(server.addr()).await;
    assert_eq!(info["max_payload"], 8);
    connect_quiet(&mut client, "").await;
    client.send_text("SUB foo 1\r\n").await;
    client.send(b"PUB foo 9\r\n123456789\r\n").await;
    assert_eq!(
        client.read_frame().await,
        Frame::Error("Maximum Payload Violation".into())
    );
    client.expect_eof().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hpub_without_headers_is_rejected_before_payload_consumption() {
    let server = TestServer::start().await;
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text("CONNECT {\"verbose\":false,\"pedantic\":false}\r\n")
        .await;
    client
        .send_text("HPUB foo 12 15\r\nNATS/1.0\r\n\r\nabc\r\n")
        .await;
    client.expect_eof().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connect_validation_errors_flush_and_close() {
    let server = TestServer::start().await;

    let (mut bad_protocol, _) = Client::connect_and_read_info(server.addr()).await;
    bad_protocol.send_text("CONNECT {\"protocol\":2}\r\n").await;
    assert_eq!(
        bad_protocol.read_frame().await,
        Frame::Error("invalid client protocol".into())
    );
    bad_protocol.expect_eof().await;

    let (mut mismatched, _) = Client::connect_and_read_info(server.addr()).await;
    mismatched
        .send_text("CONNECT {\"no_responders\":true,\"headers\":false}\r\n")
        .await;
    assert_eq!(
        mismatched.read_frame().await,
        Frame::Error("no responders requires headers support".into())
    );
    mismatched.expect_eof().await;

    // Malformed JSON is closed without an inline -ERR, as in readLoop's
    // handling of processConnect's returned JSON error.
    let (mut bad_json, _) = Client::connect_and_read_info(server.addr()).await;
    bad_json.send_text("CONNECT {not-json}\r\n").await;
    bad_json.expect_eof().await;

    let (mut wrong_type, _) = Client::connect_and_read_info(server.addr()).await;
    wrong_type
        .send_text("CONNECT {\"verbose\":\"yes\"}\r\n")
        .await;
    wrong_type.expect_eof().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fragmented_pipelined_binary_payload_round_trip() {
    let server = TestServer::start().await;
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut client, "").await;

    let payload: Vec<u8> = (0..=255u8).collect();
    let mut wire = format!("SUB bin 1\r\nPUB bin {}\r\n", payload.len()).into_bytes();
    wire.extend_from_slice(&payload);
    wire.extend_from_slice(b"\r\nPING\r\n");
    for chunk in wire.chunks(3) {
        client.send(chunk).await;
    }
    assert_eq!(
        client.read_frame().await,
        Frame::Msg {
            subject: "bin".into(),
            sid: "1".into(),
            reply: None,
            payload: payload.clone(),
        }
    );
    assert_eq!(client.read_frame().await, Frame::Pong);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_protocol_and_bad_payload_terminator_close_with_error() {
    let server = TestServer::start().await;
    let (mut unknown, _) = Client::connect_and_read_info(server.addr()).await;
    unknown.send_text("NONSENSE\r\n").await;
    assert_eq!(
        unknown.read_frame().await,
        Frame::Error("Unknown Protocol Operation".into())
    );
    unknown.expect_eof().await;

    let (mut bad_terminator, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut bad_terminator, "").await;
    bad_terminator.send(b"PUB foo 3\r\nabcXX").await;
    assert_eq!(
        bad_terminator.read_frame().await,
        Frame::Error("Unknown Protocol Operation".into())
    );
    bad_terminator.expect_eof().await;

    let (mut wrong_arity, _) = Client::connect_and_read_info(server.addr()).await;
    wrong_arity.send_text("PUB foo only-two\r\n").await;
    wrong_arity.expect_eof().await;
    server.shutdown().await;
}

#[test]
fn exported_subject_validation_sanity() {
    assert!(is_valid_subject(">"));
    assert!(!is_valid_subject("foo..bar"));
    assert_eq!(json!({"ok": true})["ok"], true);
}
