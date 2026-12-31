mod common;

use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use common::{Client, Frame, TestServer};
use nats_rs::ServerConfig;
use serde_json::{Value, json};

fn local_js_config(jetstream: bool) -> ServerConfig {
    ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        server_name: Some("nats-rs-js-test".to_owned()),
        jetstream,
        ..ServerConfig::default()
    }
}

async fn js_request(client: &mut Client, subject: &str, payload: &[u8]) -> Value {
    let frame = request_with_reply(client, subject, "_INBOX.js", payload).await;
    match frame {
        Frame::Msg { payload, .. } => {
            serde_json::from_slice(&payload).expect("JetStream JSON response")
        }
        other => panic!("expected JetStream reply, got {other:?}"),
    }
}

async fn request_with_reply(
    client: &mut Client,
    subject: &str,
    reply: &str,
    payload: &[u8],
) -> Frame {
    let header = format!("PUB {subject} {reply} {}\r\n", payload.len());
    client.send(header.as_bytes()).await;
    client.send(payload).await;
    client.send(b"\r\n").await;
    client.read_frame().await
}

async fn request_with_headers(
    client: &mut Client,
    subject: &str,
    reply: &str,
    headers: &[u8],
    payload: &[u8],
) -> Frame {
    let header = format!(
        "HPUB {subject} {reply} {} {}\r\n",
        headers.len(),
        headers.len() + payload.len()
    );
    client.send(header.as_bytes()).await;
    client.send(headers).await;
    client.send(payload).await;
    client.send(b"\r\n").await;
    client.read_frame().await
}

async fn js_publish_with_headers(
    client: &mut Client,
    subject: &str,
    headers: &[u8],
    payload: &[u8],
) -> Value {
    match request_with_headers(client, subject, "_INBOX.js", headers, payload).await {
        Frame::Msg { payload, .. } => serde_json::from_slice(&payload).expect("PubAck JSON"),
        other => panic!("expected PubAck with headers, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_stream_create_publish_get_info_purge_delete() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    let create = json!({
        "name": "ORDERS",
        "subjects": ["orders.*"],
        "storage": "memory",
    })
    .to_string();
    let created = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.ORDERS",
        create.as_bytes(),
    )
    .await;
    assert_eq!(
        created["type"],
        "io.nats.jetstream.api.v1.stream_create_response"
    );
    assert_eq!(created["did_create"], true);
    assert_eq!(created["config"]["name"], "ORDERS");
    assert_eq!(created["config"]["storage"], "memory");
    assert_eq!(created["config"]["metadata"]["_nats.ver"], "2.15.4");
    assert_eq!(created["state"]["messages"], 0);
    assert_eq!(created["state"]["first_seq"], 0);

    let ack = js_request(&mut client, "orders.new", b"hello").await;
    assert_eq!(ack, json!({"stream": "ORDERS", "seq": 1}));

    let info = js_request(&mut client, "$JS.API.STREAM.INFO.ORDERS", b"{}").await;
    assert_eq!(
        info["type"],
        "io.nats.jetstream.api.v1.stream_info_response"
    );
    assert_eq!(info["state"]["messages"], 1);
    assert_eq!(info["state"]["first_seq"], 1);
    assert_eq!(info["state"]["last_seq"], 1);
    assert_eq!(info["state"]["num_subjects"], 1);
    assert_eq!(info["cluster"]["leader"], "nats-rs-js-test");

    let message = js_request(&mut client, "$JS.API.STREAM.MSG.GET.ORDERS", b"{\"seq\":1}").await;
    assert_eq!(message["message"]["subject"], "orders.new");
    assert_eq!(message["message"]["seq"], 1);
    assert_eq!(message["message"]["data"], "aGVsbG8=");
    let by_subject = js_request(
        &mut client,
        "$JS.API.STREAM.MSG.GET.ORDERS",
        b"{\"last_by_subj\":\"orders.new\"}",
    )
    .await;
    assert_eq!(by_subject["message"]["seq"], 1);

    let purged = js_request(&mut client, "$JS.API.STREAM.PURGE.ORDERS", b"{}").await;
    assert_eq!(purged["success"], true);
    assert_eq!(purged["purged"], 1);
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.ORDERS", b"{}").await;
    assert_eq!(info["state"]["messages"], 0);
    assert_eq!(info["state"]["first_seq"], 2);
    assert_eq!(info["state"]["last_seq"], 1);

    let deleted = js_request(&mut client, "$JS.API.STREAM.DELETE.ORDERS", b"{}").await;
    assert_eq!(deleted["success"], true);
    let missing = js_request(&mut client, "$JS.API.STREAM.INFO.ORDERS", b"{}").await;
    assert_eq!(missing["error"]["code"], 404);
    assert_eq!(missing["error"]["err_code"], 10059);
    assert_eq!(missing["total"], 0);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disabled_jetstream_does_not_answer_api_requests() {
    let server = TestServer::with_config(local_js_config(false)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    client
        .send_text("PUB $JS.API.INFO _INBOX.js 2\r\n{}\r\nPING\r\n")
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    server.shutdown().await;
}

async fn setup_orders_with_consumer(client: &mut Client) {
    let create = json!({
        "name": "ORDERS",
        "subjects": ["orders.*"],
        "storage": "memory",
    })
    .to_string();
    let _ = js_request(client, "$JS.API.STREAM.CREATE.ORDERS", create.as_bytes()).await;
    for payload in [
        b"hello".as_slice(),
        b"world".as_slice(),
        b"again".as_slice(),
    ] {
        let subject = if payload == b"world" {
            "orders.urgent"
        } else {
            "orders.new"
        };
        let ack = js_request(client, subject, payload).await;
        assert_eq!(ack["stream"], "ORDERS");
    }
    let config = json!({
        "stream_name": "ORDERS",
        "config": {
            "name": "worker",
            "durable_name": "worker",
            "filter_subject": "orders.*",
            "deliver_policy": "all",
            "ack_policy": "explicit",
            "replay_policy": "instant",
        },
    })
    .to_string();
    let created = js_request(
        client,
        "$JS.API.CONSUMER.CREATE.ORDERS.worker.orders.*",
        config.as_bytes(),
    )
    .await;
    assert_eq!(
        created["type"],
        "io.nats.jetstream.api.v1.consumer_create_response"
    );
    assert_eq!(created["name"], "worker");
    assert_eq!(created["num_pending"], 3);
    assert_eq!(created["num_ack_pending"], 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_consumer_fetches_original_subject_and_explicit_ack_updates_info() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nSUB _INBOX.pull 2\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    setup_orders_with_consumer(&mut client).await;

    let frame = request_with_reply(
        &mut client,
        "$JS.API.CONSUMER.MSG.NEXT.ORDERS.worker",
        "_INBOX.pull",
        b"{\"batch\":1}",
    )
    .await;
    let (ack_reply, payload) = match frame {
        Frame::Msg {
            subject,
            sid,
            reply,
            payload,
        } => {
            assert_eq!(subject, "orders.new");
            assert_eq!(sid, "2");
            assert_eq!(payload, b"hello");
            (reply.expect("ACK reply subject"), payload)
        }
        other => panic!("expected delivered JetStream message, got {other:?}"),
    };
    assert!(ack_reply.starts_with("$JS.ACK.ORDERS.worker."));
    assert_eq!(payload, b"hello");
    send_raw_pub(&mut client, &ack_reply, b"").await;
    client.send_text("PING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    let info = js_request(&mut client, "$JS.API.CONSUMER.INFO.ORDERS.worker", b"{}").await;
    assert_eq!(info["delivered"]["consumer_seq"], 1);
    assert_eq!(info["delivered"]["stream_seq"], 1);
    assert_eq!(info["ack_floor"]["consumer_seq"], 1);
    assert_eq!(info["ack_floor"]["stream_seq"], 1);
    assert_eq!(info["num_ack_pending"], 0);
    assert_eq!(info["num_pending"], 2);

    let frame = request_with_reply(
        &mut client,
        "$JS.API.CONSUMER.MSG.NEXT.ORDERS.worker",
        "_INBOX.pull",
        b"{\"batch\":1}",
    )
    .await;
    let (ack_reply, subject) = match frame {
        Frame::Msg {
            subject,
            reply,
            payload,
            ..
        } => {
            assert_eq!(payload, b"world");
            (reply.expect("ACK reply subject"), subject)
        }
        other => panic!("expected second delivered message, got {other:?}"),
    };
    assert_eq!(subject, "orders.urgent");
    send_raw_pub(&mut client, &ack_reply, b"").await;
    client.send_text("PING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let info = js_request(&mut client, "$JS.API.CONSUMER.INFO.ORDERS.worker", b"{}").await;
    assert_eq!(info["delivered"]["consumer_seq"], 2);
    assert_eq!(info["ack_floor"]["stream_seq"], 2);
    assert_eq!(info["num_pending"], 1);

    let deleted = js_request(&mut client, "$JS.API.CONSUMER.DELETE.ORDERS.worker", b"{}").await;
    assert_eq!(deleted["success"], true);
    let missing = js_request(&mut client, "$JS.API.CONSUMER.INFO.ORDERS.worker", b"{}").await;
    assert_eq!(missing["error"]["code"], 404);
    assert_eq!(missing["error"]["err_code"], 10014);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_no_wait_with_no_messages_returns_404_status() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nSUB _INBOX.pull 2\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    setup_orders_with_consumer(&mut client).await;

    let config = json!({
        "stream_name": "ORDERS",
        "config": {
            "name": "empty",
            "filter_subject": "orders.never",
            "deliver_policy": "all",
            "ack_policy": "explicit",
            "replay_policy": "instant",
        },
    })
    .to_string();
    let created = js_request(
        &mut client,
        "$JS.API.CONSUMER.CREATE.ORDERS.empty.orders.never",
        config.as_bytes(),
    )
    .await;
    assert_eq!(created["num_pending"], 0);

    let frame = request_with_reply(
        &mut client,
        "$JS.API.CONSUMER.MSG.NEXT.ORDERS.empty",
        "_INBOX.pull",
        b"{\"batch\":1,\"no_wait\":true}",
    )
    .await;
    match frame {
        Frame::Hmsg {
            subject,
            headers,
            payload,
            ..
        } => {
            assert_eq!(subject, "_INBOX.pull");
            assert!(headers.starts_with(b"NATS/1.0 404"));
            assert!(payload.is_empty());
        }
        other => panic!("expected 404 status HMSG, got {other:?}"),
    }
    server.shutdown().await;
}

async fn send_raw_pub(client: &mut Client, subject: &str, payload: &[u8]) {
    let header = format!("PUB {subject} {}\r\n", payload.len());
    client.send(header.as_bytes()).await;
    client.send(payload).await;
    client.send(b"\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nak_redelivers_immediately_and_ack_floor_advances_only_on_ack() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nSUB _INBOX.pull 2\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    setup_orders_with_consumer(&mut client).await;

    let frame = request_with_reply(
        &mut client,
        "$JS.API.CONSUMER.MSG.NEXT.ORDERS.worker",
        "_INBOX.pull",
        b"{\"batch\":1}",
    )
    .await;
    let ack_reply = match frame {
        Frame::Msg {
            subject,
            reply,
            payload,
            ..
        } => {
            assert_eq!(subject, "orders.new");
            assert_eq!(payload, b"hello");
            reply.expect("ACK reply")
        }
        other => panic!("expected first delivery, got {other:?}"),
    };
    assert!(ack_reply.starts_with("$JS.ACK.ORDERS.worker.1.1.1."));
    send_raw_pub(&mut client, &ack_reply, b"-NAK").await;
    client.send_text("PING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    let info = js_request(&mut client, "$JS.API.CONSUMER.INFO.ORDERS.worker", b"{}").await;
    assert_eq!(info["delivered"]["consumer_seq"], 1);
    assert_eq!(info["num_ack_pending"], 1);
    assert_eq!(info["num_redelivered"], 0);
    assert_eq!(info["ack_floor"]["stream_seq"], 0);

    let frame = request_with_reply(
        &mut client,
        "$JS.API.CONSUMER.MSG.NEXT.ORDERS.worker",
        "_INBOX.pull",
        b"{\"batch\":1}",
    )
    .await;
    let ack_reply = match frame {
        Frame::Msg {
            subject,
            reply,
            payload,
            ..
        } => {
            assert_eq!(subject, "orders.new");
            assert_eq!(payload, b"hello");
            reply.expect("redelivery ACK reply")
        }
        other => panic!("expected NAK redelivery, got {other:?}"),
    };
    assert!(ack_reply.starts_with("$JS.ACK.ORDERS.worker.2.1.2."));
    let info = js_request(&mut client, "$JS.API.CONSUMER.INFO.ORDERS.worker", b"{}").await;
    assert_eq!(info["delivered"]["consumer_seq"], 2);
    assert_eq!(info["delivered"]["stream_seq"], 1);
    assert_eq!(info["num_redelivered"], 1);
    assert_eq!(info["num_ack_pending"], 1);
    assert_eq!(info["ack_floor"]["stream_seq"], 0);

    send_raw_pub(&mut client, &ack_reply, b"").await;
    client.send_text("PING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let info = js_request(&mut client, "$JS.API.CONSUMER.INFO.ORDERS.worker", b"{}").await;
    assert_eq!(info["ack_floor"]["consumer_seq"], 2);
    assert_eq!(info["ack_floor"]["stream_seq"], 1);
    assert_eq!(info["num_ack_pending"], 0);
    assert_eq!(info["num_redelivered"], 0);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_message_is_redelivered_after_ack_wait_elapses() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nSUB _INBOX.pull 2\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    let create = json!({
        "name": "RETRY",
        "subjects": ["retry.*"],
        "storage": "memory",
    })
    .to_string();
    let _ = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.RETRY",
        create.as_bytes(),
    )
    .await;
    let ack = js_request(&mut client, "retry.a", b"one").await;
    assert_eq!(ack["seq"], 1);
    let config = json!({
        "stream_name": "RETRY",
        "config": {
            "name": "slow",
            "durable_name": "slow",
            "filter_subject": "retry.*",
            "ack_wait": 50_000_000u64,
            "deliver_policy": "all",
            "ack_policy": "explicit",
            "replay_policy": "instant",
        },
    })
    .to_string();
    let created = js_request(
        &mut client,
        "$JS.API.CONSUMER.CREATE.RETRY.slow.retry.*",
        config.as_bytes(),
    )
    .await;
    assert_eq!(created["config"]["ack_wait"], 50_000_000u64);

    let frame = request_with_reply(
        &mut client,
        "$JS.API.CONSUMER.MSG.NEXT.RETRY.slow",
        "_INBOX.pull",
        b"{\"batch\":1}",
    )
    .await;
    let ack_reply = match frame {
        Frame::Msg {
            subject,
            reply,
            payload,
            ..
        } => {
            assert_eq!(subject, "retry.a");
            assert_eq!(payload, b"one");
            reply.expect("ACK reply")
        }
        other => panic!("expected first retry delivery, got {other:?}"),
    };
    tokio::time::sleep(Duration::from_millis(80)).await;
    let frame = request_with_reply(
        &mut client,
        "$JS.API.CONSUMER.MSG.NEXT.RETRY.slow",
        "_INBOX.pull",
        b"{\"batch\":1}",
    )
    .await;
    let (redelivered_reply, redelivered) = match frame {
        Frame::Msg {
            subject,
            reply,
            payload,
            ..
        } => {
            assert_eq!(subject, "retry.a");
            assert_eq!(payload, b"one");
            (reply.expect("ACK reply"), payload)
        }
        other => panic!("expected ack_wait redelivery, got {other:?}"),
    };
    assert_eq!(redelivered, b"one");
    assert!(redelivered_reply.starts_with("$JS.ACK.RETRY.slow.2.1.2."));
    let info = js_request(&mut client, "$JS.API.CONSUMER.INFO.RETRY.slow", b"{}").await;
    assert_eq!(info["delivered"]["consumer_seq"], 2);
    assert_eq!(info["delivered"]["stream_seq"], 1);
    assert_eq!(info["num_redelivered"], 1);
    assert_eq!(info["num_ack_pending"], 1);
    send_raw_pub(&mut client, &ack_reply, b"").await;
    client.send_text("PING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_consumer_delivers_existing_and_new_messages_to_deliver_subject() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    let create = json!({
        "name": "ORDERS",
        "subjects": ["orders.*"],
        "storage": "memory",
    })
    .to_string();
    let _ = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.ORDERS",
        create.as_bytes(),
    )
    .await;
    assert_eq!(js_request(&mut client, "orders.a", b"one").await["seq"], 1);
    assert_eq!(js_request(&mut client, "orders.b", b"two").await["seq"], 2);

    let config = json!({
        "stream_name": "ORDERS",
        "config": {
            "name": "pusher",
            "durable_name": "pusher",
            "deliver_subject": "_INBOX.deliver",
            "filter_subject": "orders.*",
            "deliver_policy": "all",
            "ack_policy": "explicit",
            "replay_policy": "instant",
        },
    })
    .to_string();
    let created = js_request(
        &mut client,
        "$JS.API.CONSUMER.CREATE.ORDERS.pusher.orders.*",
        config.as_bytes(),
    )
    .await;
    assert_eq!(created["config"]["deliver_subject"], "_INBOX.deliver");
    assert!(created["config"].get("max_waiting").is_none());

    client.send_text("SUB _INBOX.deliver 3\r\nPING\r\n").await;
    let mut ack_replies = Vec::new();
    for (expected_subject, expected_payload) in [
        ("orders.a", b"one".as_slice()),
        ("orders.b", b"two".as_slice()),
    ] {
        match client.read_frame().await {
            Frame::Msg {
                subject,
                sid,
                reply,
                payload,
            } => {
                assert_eq!(subject, expected_subject);
                assert_eq!(sid, "3");
                assert_eq!(payload, expected_payload);
                let reply = reply.expect("push ACK reply");
                assert!(reply.starts_with("$JS.ACK.ORDERS.pusher."));
                ack_replies.push(reply);
            }
            other => panic!("expected existing push delivery, got {other:?}"),
        }
    }
    assert_eq!(client.read_frame().await, Frame::Pong);
    for reply in ack_replies {
        send_raw_pub(&mut client, &reply, b"").await;
    }
    client.send_text("PING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    let info = js_request(&mut client, "$JS.API.CONSUMER.INFO.ORDERS.pusher", b"{}").await;
    assert_eq!(info["delivered"]["consumer_seq"], 2);
    assert_eq!(info["delivered"]["stream_seq"], 2);
    assert_eq!(info["ack_floor"]["consumer_seq"], 2);
    assert_eq!(info["num_ack_pending"], 0);
    assert_eq!(info["num_pending"], 0);

    let pushed = request_with_reply(&mut client, "orders.c", "_INBOX.js", b"three").await;
    let (reply, payload) = match pushed {
        Frame::Msg {
            subject,
            sid,
            reply,
            payload,
        } => {
            assert_eq!(subject, "orders.c");
            assert_eq!(sid, "3");
            assert_eq!(payload, b"three");
            (reply.expect("new push ACK reply"), payload)
        }
        other => panic!("expected new push delivery, got {other:?}"),
    };
    assert_eq!(payload, b"three");
    let ack = match client.read_frame().await {
        Frame::Msg {
            subject,
            sid,
            payload,
            ..
        } => {
            assert_eq!(subject, "_INBOX.js");
            assert_eq!(sid, "1");
            serde_json::from_slice::<Value>(&payload).unwrap()
        }
        other => panic!("expected PubAck for new push message, got {other:?}"),
    };
    assert_eq!(ack, json!({"stream": "ORDERS", "seq": 3}));
    send_raw_pub(&mut client, &reply, b"").await;
    client.send_text("PING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let info = js_request(&mut client, "$JS.API.CONSUMER.INFO.ORDERS.pusher", b"{}").await;
    assert_eq!(info["delivered"]["consumer_seq"], 3);
    assert_eq!(info["delivered"]["stream_seq"], 3);
    assert_eq!(info["ack_floor"]["consumer_seq"], 3);
    assert_eq!(info["ack_floor"]["stream_seq"], 3);
    assert_eq!(info["num_pending"], 0);
    assert_eq!(info["num_ack_pending"], 0);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_update_list_names_and_message_delete() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    for (name, subjects) in [("ORDERS", "orders.*"), ("AUDIT", "audit.*")] {
        let create = json!({
            "name": name,
            "subjects": [subjects],
            "storage": "memory",
        })
        .to_string();
        let _ = js_request(
            &mut client,
            &format!("$JS.API.STREAM.CREATE.{name}"),
            create.as_bytes(),
        )
        .await;
    }
    for (subject, payload) in [
        ("orders.new", b"hello".as_slice()),
        ("orders.urgent", b"world".as_slice()),
        ("orders.new", b"again".as_slice()),
    ] {
        let ack = js_request(&mut client, subject, payload).await;
        assert_eq!(ack["stream"], "ORDERS");
    }

    let update = json!({
        "name": "ORDERS",
        "subjects": ["orders.*"],
        "max_msgs": 100,
        "description": "updated",
        "storage": "memory",
    })
    .to_string();
    let updated = js_request(
        &mut client,
        "$JS.API.STREAM.UPDATE.ORDERS",
        update.as_bytes(),
    )
    .await;
    assert_eq!(
        updated["type"],
        "io.nats.jetstream.api.v1.stream_update_response"
    );
    assert_eq!(updated["config"]["description"], "updated");
    assert_eq!(updated["config"]["max_msgs"], 100);
    assert_eq!(updated["state"]["messages"], 3);

    let list = js_request(&mut client, "$JS.API.STREAM.LIST", b"{}").await;
    assert_eq!(
        list["type"],
        "io.nats.jetstream.api.v1.stream_list_response"
    );
    assert_eq!(list["total"], 2);
    assert_eq!(list["offset"], 0);
    assert_eq!(list["limit"], 256);
    assert_eq!(list["streams"][0]["config"]["name"], "AUDIT");
    assert_eq!(list["streams"][1]["config"]["name"], "ORDERS");
    assert_eq!(list["streams"][1]["config"]["description"], "updated");
    assert_eq!(
        list["streams"][0]["config"]["metadata"]["_nats.req.level"],
        "0"
    );
    assert!(
        list["streams"][0]["config"]["metadata"]
            .get("_nats.ver")
            .is_none()
    );
    let list_offset = js_request(&mut client, "$JS.API.STREAM.LIST", b"{\"offset\":1}").await;
    assert_eq!(list_offset["total"], 2);
    assert_eq!(list_offset["offset"], 1);
    assert_eq!(list_offset["streams"].as_array().unwrap().len(), 1);
    assert_eq!(list_offset["streams"][0]["config"]["name"], "ORDERS");

    let names = js_request(&mut client, "$JS.API.STREAM.NAMES", b"{}").await;
    assert_eq!(
        names["type"],
        "io.nats.jetstream.api.v1.stream_names_response"
    );
    assert_eq!(names["total"], 2);
    assert_eq!(names["limit"], 1024);
    assert_eq!(names["streams"], json!(["AUDIT", "ORDERS"]));
    let names_offset = js_request(&mut client, "$JS.API.STREAM.NAMES", b"{\"offset\":1}").await;
    assert_eq!(names_offset["total"], 2);
    assert_eq!(names_offset["offset"], 1);
    assert_eq!(names_offset["streams"], json!(["ORDERS"]));

    let deleted = js_request(
        &mut client,
        "$JS.API.STREAM.MSG.DELETE.ORDERS",
        b"{\"seq\":2}",
    )
    .await;
    assert_eq!(
        deleted["type"],
        "io.nats.jetstream.api.v1.stream_msg_delete_response"
    );
    assert_eq!(deleted["success"], true);
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.ORDERS", b"{}").await;
    assert_eq!(info["state"]["messages"], 2);
    assert_eq!(info["state"]["num_deleted"], 1);
    assert_eq!(info["state"]["first_seq"], 1);
    assert_eq!(info["state"]["last_seq"], 3);
    assert_eq!(info["state"]["num_subjects"], 1);

    let missing = js_request(&mut client, "$JS.API.STREAM.MSG.GET.ORDERS", b"{\"seq\":2}").await;
    assert_eq!(missing["error"]["code"], 404);
    assert_eq!(missing["error"]["err_code"], 10037);
    assert_eq!(missing["error"]["description"], "no message found");
    let remaining = js_request(&mut client, "$JS.API.STREAM.MSG.GET.ORDERS", b"{\"seq\":3}").await;
    assert_eq!(remaining["message"]["data"], "YWdhaW4=");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn official_client_zero_value_stream_limits_normalize_to_unlimited() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    // Mirrors the JSON serialized by official async-nats 0.53 typed
    // jetstream::stream::Config::default() with only name/subjects/storage set.
    let create = json!({
        "name": "ORDERS",
        "max_bytes": 0,
        "max_msgs": 0,
        "max_msgs_per_subject": 0,
        "discard": "old",
        "subjects": ["orders.>"],
        "retention": "limits",
        "max_consumers": 0,
        "max_age": 0,
        "max_msg_size": 0,
        "storage": "memory",
        "num_replicas": 0,
        "duplicate_window": 0,
    })
    .to_string();
    let created = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.ORDERS",
        create.as_bytes(),
    )
    .await;
    assert_eq!(created["did_create"], true, "{created}");
    for key in [
        "max_consumers",
        "max_msgs",
        "max_bytes",
        "max_msgs_per_subject",
        "max_msg_size",
    ] {
        assert_eq!(created["config"][key], -1, "zero {key} must mean unlimited");
    }
    assert_eq!(created["config"]["num_replicas"], 1);
    assert_eq!(created["config"]["max_age"], 0);
    assert_eq!(created["config"]["duplicate_window"], 120_000_000_000u64);
    assert_eq!(created["config"]["retention"], "limits");
    assert_eq!(created["config"]["discard"], "old");
    assert_eq!(created["config"]["subjects"], json!(["orders.>"]));

    let first = js_request(&mut client, "orders.new", b"hello").await;
    assert_eq!(first, json!({"stream": "ORDERS", "seq": 1}));
    let second = js_request(&mut client, "orders.new", b"world!!").await;
    assert_eq!(second, json!({"stream": "ORDERS", "seq": 2}));
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.ORDERS", b"{}").await;
    assert_eq!(info["state"]["messages"], 2);
    assert_eq!(info["state"]["first_seq"], 1);
    assert_eq!(info["state"]["last_seq"], 2);
    assert_eq!(info["state"]["bytes"], 64);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn purge_seq_filter_keep_and_next_by_subj_lookup() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    async fn populate(client: &mut Client, stream: &str, prefix: &str) {
        let create = json!({
            "name": stream,
            "subjects": [format!("{prefix}.*")],
            "storage": "memory",
        })
        .to_string();
        let _ = js_request(
            client,
            &format!("$JS.API.STREAM.CREATE.{stream}"),
            create.as_bytes(),
        )
        .await;
        for (index, suffix) in ["a", "b", "a", "b", "a"].into_iter().enumerate() {
            let ack = js_request(
                client,
                &format!("{prefix}.{suffix}"),
                (index + 1).to_string().as_bytes(),
            )
            .await;
            assert_eq!(ack["seq"], index + 1);
        }
    }

    populate(&mut client, "ORDERS", "orders").await;
    let purged = js_request(&mut client, "$JS.API.STREAM.PURGE.ORDERS", b"{\"seq\":2}").await;
    assert_eq!(purged["purged"], 1);
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.ORDERS", b"{}").await;
    assert_eq!(info["state"]["messages"], 4);
    assert_eq!(info["state"]["first_seq"], 2);
    assert_eq!(info["state"]["last_seq"], 5);
    let purged = js_request(
        &mut client,
        "$JS.API.STREAM.PURGE.ORDERS",
        b"{\"filter\":\"orders.b\"}",
    )
    .await;
    assert_eq!(purged["purged"], 2);
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.ORDERS", b"{}").await;
    assert_eq!(info["state"]["messages"], 2);
    assert_eq!(info["state"]["first_seq"], 3);
    assert_eq!(info["state"]["last_seq"], 5);
    assert_eq!(info["state"]["num_deleted"], 1);
    assert_eq!(info["state"]["num_subjects"], 1);
    let purged = js_request(&mut client, "$JS.API.STREAM.PURGE.ORDERS", b"{\"keep\":1}").await;
    assert_eq!(purged["purged"], 1);
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.ORDERS", b"{}").await;
    assert_eq!(info["state"]["messages"], 1);
    assert_eq!(info["state"]["first_seq"], 5);
    assert_eq!(info["state"]["last_seq"], 5);

    populate(&mut client, "ORDERS2", "orders2").await;
    let purged = js_request(
        &mut client,
        "$JS.API.STREAM.PURGE.ORDERS2",
        b"{\"filter\":\"orders2.a\",\"keep\":1}",
    )
    .await;
    assert_eq!(purged["purged"], 2);
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.ORDERS2", b"{}").await;
    assert_eq!(info["state"]["messages"], 3);
    assert_eq!(info["state"]["first_seq"], 2);
    assert_eq!(info["state"]["last_seq"], 5);
    assert_eq!(info["state"]["num_deleted"], 1);
    assert_eq!(info["state"]["num_subjects"], 2);

    let create = json!({
        "name": "LOOKUP",
        "subjects": ["lookup.*"],
        "storage": "memory",
    })
    .to_string();
    let _ = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.LOOKUP",
        create.as_bytes(),
    )
    .await;
    for (subject, payload) in [
        ("lookup.a", b"one".as_slice()),
        ("lookup.b", b"two".as_slice()),
        ("lookup.a", b"three".as_slice()),
        ("lookup.b", b"four".as_slice()),
    ] {
        let _ = js_request(&mut client, subject, payload).await;
    }
    let found = js_request(
        &mut client,
        "$JS.API.STREAM.MSG.GET.LOOKUP",
        b"{\"seq\":1,\"next_by_subj\":\"lookup.b\"}",
    )
    .await;
    assert_eq!(found["message"]["seq"], 2);
    assert_eq!(found["message"]["subject"], "lookup.b");
    assert_eq!(found["message"]["data"], "dHdv");
    let found = js_request(
        &mut client,
        "$JS.API.STREAM.MSG.GET.LOOKUP",
        b"{\"seq\":3,\"next_by_subj\":\"lookup.b\"}",
    )
    .await;
    assert_eq!(found["message"]["seq"], 4);
    assert_eq!(found["message"]["data"], "Zm91cg==");
    let found = js_request(
        &mut client,
        "$JS.API.STREAM.MSG.GET.LOOKUP",
        b"{\"next_by_subj\":\"lookup.a\"}",
    )
    .await;
    assert_eq!(found["message"]["seq"], 1);
    let found = js_request(
        &mut client,
        "$JS.API.STREAM.MSG.GET.LOOKUP",
        b"{\"seq\":1,\"next_by_subj\":\"lookup.*\"}",
    )
    .await;
    assert_eq!(found["message"]["seq"], 1);
    let missing = js_request(
        &mut client,
        "$JS.API.STREAM.MSG.GET.LOOKUP",
        b"{\"seq\":5,\"next_by_subj\":\"lookup.b\"}",
    )
    .await;
    assert_eq!(missing["error"]["code"], 404);
    assert_eq!(missing["error"]["err_code"], 10037);
    assert_eq!(missing["error"]["description"], "no message found");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_get_returns_message_headers_and_status_errors() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    let create = json!({
        "name": "ORDERS",
        "subjects": ["orders.*"],
        "storage": "memory",
        "allow_direct": true,
    })
    .to_string();
    let _ = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.ORDERS",
        create.as_bytes(),
    )
    .await;
    for (subject, payload) in [
        ("orders.a", b"one".as_slice()),
        ("orders.b", b"two".as_slice()),
        ("orders.a", b"three".as_slice()),
        ("orders.b", b"four".as_slice()),
    ] {
        let _ = js_request(&mut client, subject, payload).await;
    }

    async fn direct_request(
        client: &mut Client,
        subject: &str,
        payload: &[u8],
    ) -> (Vec<u8>, Vec<u8>, Option<String>) {
        match request_with_reply(client, subject, "_INBOX.js", payload).await {
            Frame::Hmsg {
                subject,
                sid,
                reply,
                headers,
                payload,
            } => {
                assert_eq!(subject, "_INBOX.js");
                assert_eq!(sid, "1");
                (headers, payload, reply)
            }
            other => panic!("expected direct get HMSG, got {other:?}"),
        }
    }

    let (headers, payload, reply) =
        direct_request(&mut client, "$JS.API.DIRECT.GET.ORDERS", b"{\"seq\":1}").await;
    assert!(reply.is_none());
    assert_eq!(payload, b"one");
    let text = std::str::from_utf8(&headers).unwrap();
    assert!(text.contains("Nats-Stream: ORDERS\r\n"));
    assert!(text.contains("Nats-Subject: orders.a\r\n"));
    assert!(text.contains("Nats-Sequence: 1\r\n"));
    assert!(text.contains("Nats-Time-Stamp: "));

    let (headers, payload, _) =
        direct_request(&mut client, "$JS.API.DIRECT.GET.ORDERS", b"{\"seq\":3}").await;
    assert_eq!(payload, b"three");
    assert!(
        std::str::from_utf8(&headers)
            .unwrap()
            .contains("Nats-Sequence: 3\r\n")
    );

    let (_, payload, _) = direct_request(
        &mut client,
        "$JS.API.DIRECT.GET.ORDERS",
        b"{\"last_by_subj\":\"orders.a\"}",
    )
    .await;
    assert_eq!(payload, b"three");
    let (headers, payload, _) = direct_request(
        &mut client,
        "$JS.API.DIRECT.GET.ORDERS",
        b"{\"seq\":1,\"next_by_subj\":\"orders.b\"}",
    )
    .await;
    assert_eq!(payload, b"two");
    assert!(
        std::str::from_utf8(&headers)
            .unwrap()
            .contains("Nats-Sequence: 2\r\n")
    );
    let (_, payload, _) =
        direct_request(&mut client, "$JS.API.DIRECT.GET.ORDERS.orders.a", b"").await;
    assert_eq!(payload, b"three");

    let (headers, payload, _) =
        direct_request(&mut client, "$JS.API.DIRECT.GET.ORDERS", b"{\"seq\":9}").await;
    assert!(payload.is_empty());
    assert!(
        std::str::from_utf8(&headers)
            .unwrap()
            .starts_with("NATS/1.0 404 Message Not Found")
    );

    let create = json!({
        "name": "NODIRECT",
        "subjects": ["n.*"],
        "storage": "memory",
        "allow_direct": false,
    })
    .to_string();
    let _ = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.NODIRECT",
        create.as_bytes(),
    )
    .await;
    let _ = js_request(&mut client, "n.a", b"x").await;
    let (headers, payload, _) =
        direct_request(&mut client, "$JS.API.DIRECT.GET.NODIRECT", b"{\"seq\":1}").await;
    assert!(payload.is_empty());
    assert!(
        std::str::from_utf8(&headers)
            .unwrap()
            .starts_with("NATS/1.0 503 No Responders")
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn key_value_put_get_delete_create_update_purge_with_expected_sequence() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let create = json!({
        "name": "KV_CONFIG",
        "subjects": ["$KV.CONFIG.>"],
        "storage": "memory",
        "allow_rollup_hdrs": true,
        "allow_msg_ttl": true,
        "deny_delete": true,
        "discard": "new",
        "max_msgs_per_subject": 1,
    })
    .to_string();
    let created = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.KV_CONFIG",
        create.as_bytes(),
    )
    .await;
    assert_eq!(created["config"]["max_msgs_per_subject"], 1);
    assert_eq!(created["config"]["allow_rollup_hdrs"], true);
    assert_eq!(created["config"]["allow_msg_ttl"], true);
    assert_eq!(created["config"]["metadata"]["_nats.req.level"], "1");

    let ack = js_request(&mut client, "$KV.CONFIG.db.host", b"localhost").await;
    assert_eq!(ack, json!({"stream": "KV_CONFIG", "seq": 1}));
    let message = js_request(
        &mut client,
        "$JS.API.STREAM.MSG.GET.KV_CONFIG",
        b"{\"last_by_subj\":\"$KV.CONFIG.db.host\"}",
    )
    .await;
    assert_eq!(message["message"]["seq"], 1);
    assert_eq!(message["message"]["data"], "bG9jYWxob3N0");
    let ack = js_request(&mut client, "$KV.CONFIG.db.host", b"remote").await;
    assert_eq!(ack, json!({"stream": "KV_CONFIG", "seq": 2}));
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.KV_CONFIG", b"{}").await;
    assert_eq!(info["state"]["messages"], 1);
    assert_eq!(info["state"]["first_seq"], 2);
    assert_eq!(info["state"]["last_seq"], 2);
    let message = js_request(
        &mut client,
        "$JS.API.STREAM.MSG.GET.KV_CONFIG",
        b"{\"last_by_subj\":\"$KV.CONFIG.db.host\"}",
    )
    .await;
    assert_eq!(message["message"]["data"], "cmVtb3Rl");

    let delete_headers = b"NATS/1.0\r\nKV-Operation: DEL\r\n\r\n";
    let Frame::Msg { payload, .. } = request_with_headers(
        &mut client,
        "$KV.CONFIG.db.host",
        "_INBOX.js",
        delete_headers,
        b"",
    )
    .await
    else {
        panic!("expected delete PubAck");
    };
    assert_eq!(serde_json::from_slice::<Value>(&payload).unwrap()["seq"], 3);
    let message = js_request(
        &mut client,
        "$JS.API.STREAM.MSG.GET.KV_CONFIG",
        b"{\"last_by_subj\":\"$KV.CONFIG.db.host\"}",
    )
    .await;
    assert_eq!(message["message"]["seq"], 3);
    assert_eq!(message["message"]["data"], "");
    let hdrs = message["message"]["hdrs"].as_str().unwrap();
    assert!(!hdrs.is_empty());

    let expected_zero = b"NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 0\r\n\r\n";
    let Frame::Msg { payload, .. } = request_with_headers(
        &mut client,
        "$KV.CONFIG.db.host",
        "_INBOX.js",
        expected_zero,
        b"again",
    )
    .await
    else {
        panic!("expected expected-sequence error");
    };
    let error: Value = serde_json::from_slice(&payload).unwrap();
    assert_eq!(error["error"]["code"], 400);
    assert_eq!(error["error"]["err_code"], 10071);
    assert_eq!(error["error"]["description"], "wrong last sequence: 3");
    assert_eq!(error["seq"], 0);

    let expected_three = b"NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 3\r\n\r\n";
    let Frame::Msg { payload, .. } = request_with_headers(
        &mut client,
        "$KV.CONFIG.db.host",
        "_INBOX.js",
        expected_three,
        b"new",
    )
    .await
    else {
        panic!("expected create-after-delete PubAck");
    };
    assert_eq!(serde_json::from_slice::<Value>(&payload).unwrap()["seq"], 4);

    for (expected, subject, payload) in [
        ("0", "$KV.CONFIG.db.host", b"again".as_slice()),
        ("1", "$KV.CONFIG.db.host", b"stale".as_slice()),
    ] {
        let headers =
            format!("NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: {expected}\r\n\r\n");
        let Frame::Msg { payload, .. } = request_with_headers(
            &mut client,
            subject,
            "_INBOX.js",
            headers.as_bytes(),
            payload,
        )
        .await
        else {
            panic!("expected sequence error");
        };
        let error: Value = serde_json::from_slice(&payload).unwrap();
        assert_eq!(error["error"]["err_code"], 10071);
        assert_eq!(error["error"]["description"], "wrong last sequence: 4");
    }

    let expected_four = b"NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 4\r\n\r\n";
    let Frame::Msg { payload, .. } = request_with_headers(
        &mut client,
        "$KV.CONFIG.db.host",
        "_INBOX.js",
        expected_four,
        b"version5",
    )
    .await
    else {
        panic!("expected update PubAck");
    };
    assert_eq!(serde_json::from_slice::<Value>(&payload).unwrap()["seq"], 5);
    let message = js_request(
        &mut client,
        "$JS.API.STREAM.MSG.GET.KV_CONFIG",
        b"{\"last_by_subj\":\"$KV.CONFIG.db.host\"}",
    )
    .await;
    assert_eq!(message["message"]["data"], "dmVyc2lvbjU=");

    let purge_headers = b"NATS/1.0\r\nKV-Operation: PURGE\r\nNats-Rollup: sub\r\n\r\n";
    let Frame::Msg { payload, .. } = request_with_headers(
        &mut client,
        "$KV.CONFIG.db.host",
        "_INBOX.js",
        purge_headers,
        b"",
    )
    .await
    else {
        panic!("expected purge PubAck");
    };
    assert_eq!(serde_json::from_slice::<Value>(&payload).unwrap()["seq"], 6);
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.KV_CONFIG", b"{}").await;
    assert_eq!(info["state"]["messages"], 1);
    assert_eq!(info["state"]["first_seq"], 6);
    assert_eq!(info["state"]["last_seq"], 6);
    assert_eq!(info["state"]["num_subjects"], 1);
    assert!(info["state"].get("num_deleted").is_none());
    let message = js_request(
        &mut client,
        "$JS.API.STREAM.MSG.GET.KV_CONFIG",
        b"{\"last_by_subj\":\"$KV.CONFIG.db.host\"}",
    )
    .await;
    assert_eq!(message["message"]["seq"], 6);
    assert_eq!(message["message"]["data"], "");
    assert!(message["message"].get("hdrs").is_some());
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_max_limits_discard_new_size_limit_and_dedup() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    let create = json!({
        "name": "LIMITS",
        "subjects": ["lim.*"],
        "storage": "memory",
        "max_msgs": 3,
    })
    .to_string();
    let _ = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.LIMITS",
        create.as_bytes(),
    )
    .await;
    for index in 1..=5 {
        let ack = js_request(&mut client, "lim.a", index.to_string().as_bytes()).await;
        assert_eq!(ack["stream"], "LIMITS");
        assert_eq!(ack["seq"], index);
    }
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.LIMITS", b"{}").await;
    assert_eq!(info["state"]["messages"], 3);
    assert_eq!(info["state"]["first_seq"], 3);
    assert_eq!(info["state"]["last_seq"], 5);

    let create = json!({
        "name": "DISCARDNEW",
        "subjects": ["dn.*"],
        "storage": "memory",
        "max_msgs": 3,
        "discard": "new",
    })
    .to_string();
    let _ = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.DISCARDNEW",
        create.as_bytes(),
    )
    .await;
    for index in 1..=3 {
        let ack = js_request(&mut client, "dn.a", index.to_string().as_bytes()).await;
        assert_eq!(ack["seq"], index);
    }
    for index in 4..=5 {
        let error = js_request(&mut client, "dn.a", index.to_string().as_bytes()).await;
        assert_eq!(error["error"]["code"], 503);
        assert_eq!(error["error"]["err_code"], 10077);
        assert_eq!(error["error"]["description"], "maximum messages exceeded");
        assert_eq!(error["stream"], "DISCARDNEW");
        assert_eq!(error["seq"], 0);
    }
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.DISCARDNEW", b"{}").await;
    assert_eq!(info["state"]["messages"], 3);
    assert_eq!(info["state"]["first_seq"], 1);
    assert_eq!(info["state"]["last_seq"], 3);

    let create = json!({
        "name": "SIZE",
        "subjects": ["sz.*"],
        "storage": "memory",
        "max_msg_size": 5,
    })
    .to_string();
    let _ = js_request(&mut client, "$JS.API.STREAM.CREATE.SIZE", create.as_bytes()).await;
    assert_eq!(js_request(&mut client, "sz.a", b"12345").await["seq"], 1);
    let error = js_request(&mut client, "sz.b", b"123456").await;
    assert_eq!(error["error"]["code"], 400);
    assert_eq!(error["error"]["err_code"], 10054);
    assert_eq!(
        error["error"]["description"],
        "message size exceeds maximum allowed"
    );
    assert_eq!(error["stream"], "SIZE");
    assert_eq!(error["seq"], 0);
    assert_eq!(js_request(&mut client, "sz.c", b"").await["seq"], 2);
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.SIZE", b"{}").await;
    assert_eq!(info["state"]["messages"], 2);
    assert_eq!(info["state"]["first_seq"], 1);
    assert_eq!(info["state"]["last_seq"], 2);

    let create = json!({
        "name": "DEDUP",
        "subjects": ["dd.*"],
        "storage": "memory",
    })
    .to_string();
    let created = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.DEDUP",
        create.as_bytes(),
    )
    .await;
    assert_eq!(created["config"]["duplicate_window"], 120_000_000_000u64);
    let id1 = b"NATS/1.0\r\nNats-Msg-Id: id1\r\n\r\n";
    let id2 = b"NATS/1.0\r\nNats-Msg-Id: id2\r\n\r\n";
    let ack = js_publish_with_headers(&mut client, "dd.a", id1, b"one").await;
    assert_eq!(ack["seq"], 1);
    assert!(ack.get("duplicate").is_none());
    let ack = js_publish_with_headers(&mut client, "dd.a", id1, b"two").await;
    assert_eq!(ack["seq"], 1);
    assert_eq!(ack["duplicate"], true);
    let ack = js_publish_with_headers(&mut client, "dd.a", id2, b"three").await;
    assert_eq!(ack["seq"], 2);
    let ack = js_publish_with_headers(&mut client, "dd.a", id1, b"four").await;
    assert_eq!(ack["seq"], 1);
    assert_eq!(ack["duplicate"], true);
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.DEDUP", b"{}").await;
    assert_eq!(info["state"]["messages"], 2);
    assert_eq!(info["state"]["first_seq"], 1);
    assert_eq!(info["state"]["last_seq"], 2);
    let message = js_request(&mut client, "$JS.API.STREAM.MSG.GET.DEDUP", b"{\"seq\":1}").await;
    assert_eq!(message["message"]["data"], "b25l");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_list_and_names_sorted_paginated_with_deliver_policy_new() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let create = json!({
        "name": "ORDERS",
        "subjects": ["orders.*"],
        "storage": "memory",
    })
    .to_string();
    let _ = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.ORDERS",
        create.as_bytes(),
    )
    .await;
    for (subject, payload) in [
        ("orders.a", b"one".as_slice()),
        ("orders.b", b"two".as_slice()),
        ("orders.a", b"three".as_slice()),
    ] {
        let ack = js_request(&mut client, subject, payload).await;
        assert_eq!(ack["stream"], "ORDERS");
    }
    for (name, filter, deliver_policy, deliver_subject) in [
        ("alpha", "orders.*", "all", None),
        ("beta", "orders.b", "new", None),
        ("zeta", "orders.*", "all", Some("_INBOX.zeta")),
    ] {
        let mut config = json!({
            "name": name,
            "durable_name": name,
            "filter_subject": filter,
            "ack_policy": "explicit",
            "deliver_policy": deliver_policy,
        });
        if let Some(subject) = deliver_subject {
            config["deliver_subject"] = json!(subject);
        }
        let payload = json!({"stream_name": "ORDERS", "config": config}).to_string();
        let created = js_request(
            &mut client,
            &format!("$JS.API.CONSUMER.CREATE.ORDERS.{name}.{filter}"),
            payload.as_bytes(),
        )
        .await;
        assert_eq!(created["name"], name);
    }

    let list = js_request(&mut client, "$JS.API.CONSUMER.LIST.ORDERS", b"{}").await;
    assert_eq!(
        list["type"],
        "io.nats.jetstream.api.v1.consumer_list_response"
    );
    assert_eq!(list["total"], 3);
    assert_eq!(list["offset"], 0);
    assert_eq!(list["limit"], 256);
    assert_eq!(list["consumers"][0]["name"], "alpha");
    assert_eq!(list["consumers"][1]["name"], "beta");
    assert_eq!(list["consumers"][2]["name"], "zeta");
    assert!(list["consumers"][0].get("type").is_none());
    assert_eq!(list["consumers"][0]["num_pending"], 3);
    assert_eq!(list["consumers"][1]["num_pending"], 0);
    assert_eq!(list["consumers"][1]["delivered"]["stream_seq"], 3);
    assert_eq!(list["consumers"][1]["ack_floor"]["stream_seq"], 3);
    assert_eq!(
        list["consumers"][0]["config"]["metadata"],
        json!({"_nats.req.level": "0"})
    );
    assert_eq!(list["consumers"][2]["num_pending"], 3);
    assert_eq!(list["consumers"][1]["config"]["deliver_policy"], "new");
    let list_offset = js_request(
        &mut client,
        "$JS.API.CONSUMER.LIST.ORDERS",
        b"{\"offset\":1}",
    )
    .await;
    assert_eq!(list_offset["total"], 3);
    assert_eq!(list_offset["offset"], 1);
    assert_eq!(list_offset["consumers"].as_array().unwrap().len(), 2);
    assert_eq!(list_offset["consumers"][0]["name"], "beta");
    assert_eq!(list_offset["consumers"][1]["name"], "zeta");
    let list_offset = js_request(
        &mut client,
        "$JS.API.CONSUMER.LIST.ORDERS",
        b"{\"offset\":10}",
    )
    .await;
    assert_eq!(list_offset["total"], 3);
    assert_eq!(list_offset["offset"], 3);
    assert_eq!(list_offset["consumers"], json!([]));

    let names = js_request(&mut client, "$JS.API.CONSUMER.NAMES.ORDERS", b"{}").await;
    assert_eq!(
        names["type"],
        "io.nats.jetstream.api.v1.consumer_names_response"
    );
    assert_eq!(names["total"], 3);
    assert_eq!(names["offset"], 0);
    assert_eq!(names["limit"], 1024);
    assert_eq!(names["consumers"], json!(["alpha", "beta", "zeta"]));
    let names_offset = js_request(
        &mut client,
        "$JS.API.CONSUMER.NAMES.ORDERS",
        b"{\"offset\":1}",
    )
    .await;
    assert_eq!(names_offset["offset"], 1);
    assert_eq!(names_offset["consumers"], json!(["beta", "zeta"]));
    let names_offset = js_request(
        &mut client,
        "$JS.API.CONSUMER.NAMES.ORDERS",
        b"{\"offset\":10}",
    )
    .await;
    assert_eq!(names_offset["offset"], 3);
    assert_eq!(names_offset["consumers"], json!([]));

    for (subject, kind) in [
        ("$JS.API.CONSUMER.LIST.MISSING", "consumer_list_response"),
        ("$JS.API.CONSUMER.NAMES.MISSING", "consumer_names_response"),
    ] {
        let missing = js_request(&mut client, subject, b"{}").await;
        assert_eq!(missing["type"], format!("io.nats.jetstream.api.v1.{kind}"));
        assert_eq!(missing["error"]["code"], 404);
        assert_eq!(missing["error"]["err_code"], 10059);
        assert_eq!(missing["error"]["description"], "stream not found");
        assert_eq!(missing["total"], 0);
        assert_eq!(missing["offset"], 0);
        assert_eq!(missing["limit"], 0);
        assert_eq!(missing["consumers"], json!([]));
    }
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kv_ordered_consumers_support_keys_watch_and_history() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let create = json!({
        "name": "KV_CFG",
        "subjects": ["$KV.CFG.>"],
        "storage": "memory",
        "allow_rollup_hdrs": true,
        "allow_msg_ttl": true,
        "deny_delete": true,
        "discard": "new",
        "max_msgs_per_subject": 3,
    })
    .to_string();
    let _ = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.KV_CFG",
        create.as_bytes(),
    )
    .await;
    for value in [b"v1".as_slice(), b"v2".as_slice(), b"v3".as_slice()] {
        let ack = js_request(&mut client, "$KV.CFG.a", value).await;
        assert_eq!(ack["stream"], "KV_CFG");
    }
    assert_eq!(js_request(&mut client, "$KV.CFG.b", b"bee").await["seq"], 4);
    let delete_headers = b"NATS/1.0\r\nKV-Operation: DEL\r\n\r\n";
    let Frame::Msg { payload, .. } =
        request_with_headers(&mut client, "$KV.CFG.b", "_INBOX.js", delete_headers, b"").await
    else {
        panic!("expected delete PubAck");
    };
    assert_eq!(serde_json::from_slice::<Value>(&payload).unwrap()["seq"], 5);

    let ordered_config = json!({
        "stream_name": "KV_CFG",
        "config": {
            "deliver_subject": "_INBOX.deliver",
            "filter_subject": "$KV.CFG.>",
            "deliver_policy": "last_per_subject",
            "ack_policy": "none",
            "max_deliver": 1,
            "flow_control": true,
            "idle_heartbeat": 5_000_000_000u64,
            "headers_only": true,
            "inactive_threshold": 300_000_000_000u64,
        },
    })
    .to_string();
    let created = js_request(
        &mut client,
        "$JS.API.CONSUMER.CREATE.KV_CFG",
        ordered_config.as_bytes(),
    )
    .await;
    let ordered_name = created["name"].as_str().unwrap().to_owned();
    assert_eq!(ordered_name.len(), 8);
    assert!(
        ordered_name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric())
    );
    assert_eq!(created["config"]["deliver_policy"], "last_per_subject");
    assert_eq!(created["config"]["ack_policy"], "none");
    client.send_text("SUB _INBOX.deliver 3\r\nPING\r\n").await;
    let mut ack_replies = Vec::new();
    let Frame::Hmsg {
        subject,
        sid,
        reply,
        headers,
        payload,
    } = client.read_frame().await
    else {
        panic!("expected latest a value with headers_only size header");
    };
    assert_eq!(subject, "$KV.CFG.a");
    assert_eq!(sid, "3");
    assert!(payload.is_empty());
    assert!(
        std::str::from_utf8(&headers)
            .unwrap()
            .contains("Nats-Msg-Size: 2\r\n")
    );
    let reply = reply.unwrap();
    assert_eq!(reply.split('.').next_back(), Some("1"));
    ack_replies.push(reply);
    let Frame::Hmsg {
        subject,
        sid,
        reply,
        headers,
        payload,
    } = client.read_frame().await
    else {
        panic!("expected latest b tombstone");
    };
    assert_eq!(subject, "$KV.CFG.b");
    assert_eq!(sid, "3");
    assert!(payload.is_empty());
    assert!(
        std::str::from_utf8(&headers)
            .unwrap()
            .contains("KV-Operation: DEL")
    );
    assert!(
        std::str::from_utf8(&headers)
            .unwrap()
            .contains("Nats-Msg-Size: 0\r\n")
    );
    let reply = reply.unwrap();
    assert_eq!(reply.split('.').next_back(), Some("0"));
    ack_replies.push(reply);
    assert_eq!(client.read_frame().await, Frame::Pong);
    assert_eq!(ack_replies.len(), 2);
    let info = js_request(
        &mut client,
        &format!("$JS.API.CONSUMER.INFO.KV_CFG.{ordered_name}"),
        b"{}",
    )
    .await;
    assert_eq!(info["delivered"]["consumer_seq"], 2);
    assert_eq!(info["delivered"]["stream_seq"], 5);
    assert_eq!(info["num_ack_pending"], 0);
    assert_eq!(info["num_pending"], 0);
    // Ack-none consumers advance the ack floor with each delivery in
    // nats-server (adflr=dseq, asflr=seq).
    assert_eq!(info["ack_floor"]["consumer_seq"], 2);
    assert_eq!(info["ack_floor"]["stream_seq"], 5);

    let history_config = json!({
        "stream_name": "KV_CFG",
        "config": {
            "deliver_subject": "_INBOX.history",
            "filter_subject": "$KV.CFG.a",
            "deliver_policy": "all",
            "ack_policy": "none",
            "headers_only": false,
        },
    })
    .to_string();
    let created = js_request(
        &mut client,
        "$JS.API.CONSUMER.CREATE.KV_CFG",
        history_config.as_bytes(),
    )
    .await;
    assert_eq!(created["config"]["deliver_policy"], "all");
    client.send_text("SUB _INBOX.history 4\r\nPING\r\n").await;
    for (expected_payload, expected_pending) in [
        (b"v1".as_slice(), "2"),
        (b"v2".as_slice(), "1"),
        (b"v3".as_slice(), "0"),
    ] {
        let Frame::Msg {
            subject,
            sid,
            reply,
            payload,
        } = client.read_frame().await
        else {
            panic!("expected history delivery");
        };
        assert_eq!(subject, "$KV.CFG.a");
        assert_eq!(sid, "4");
        assert_eq!(payload, expected_payload);
        let reply = reply.unwrap();
        assert_eq!(reply.split('.').next_back(), Some(expected_pending));
    }
    assert_eq!(client.read_frame().await, Frame::Pong);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_max_age_expires_messages_and_preserves_seq_boundaries() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let create = json!({
        "name": "TTL",
        "subjects": ["ttl.*"],
        "storage": "memory",
        "max_age": 100_000_000u64,
    })
    .to_string();
    let created = js_request(&mut client, "$JS.API.STREAM.CREATE.TTL", create.as_bytes()).await;
    assert_eq!(created["config"]["max_age"], 100_000_000u64);
    assert_eq!(created["config"]["duplicate_window"], 100_000_000u64);
    for index in 1..=3 {
        let ack = js_request(&mut client, "ttl.a", index.to_string().as_bytes()).await;
        assert_eq!(ack["seq"], index);
    }
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.TTL", b"{}").await;
    assert_eq!(info["state"]["messages"], 3);
    assert_eq!(info["state"]["first_seq"], 1);
    assert_eq!(info["state"]["last_seq"], 3);
    assert_eq!(info["state"]["num_subjects"], 1);
    assert_ne!(info["state"]["first_ts"], "0001-01-01T00:00:00Z");

    tokio::time::sleep(Duration::from_millis(250)).await;
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.TTL", b"{}").await;
    assert_eq!(info["state"]["messages"], 0);
    assert_eq!(info["state"]["first_seq"], 4);
    assert_eq!(info["state"]["last_seq"], 3);
    assert_eq!(info["state"]["first_ts"], "0001-01-01T00:00:00Z");
    assert_ne!(info["state"]["last_ts"], "0001-01-01T00:00:00Z");
    assert!(info["state"].get("num_subjects").is_none());
    assert!(info["state"].get("num_deleted").is_none());
    for seq in [1, 3] {
        let missing = js_request(
            &mut client,
            "$JS.API.STREAM.MSG.GET.TTL",
            format!("{{\"seq\":{seq}}}").as_bytes(),
        )
        .await;
        assert_eq!(missing["error"]["code"], 404);
        assert_eq!(missing["error"]["err_code"], 10037);
        assert_eq!(missing["error"]["description"], "no message found");
    }
    let ack = js_request(&mut client, "ttl.a", b"4").await;
    assert_eq!(ack["seq"], 4);
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.TTL", b"{}").await;
    assert_eq!(info["state"]["messages"], 1);
    assert_eq!(info["state"]["first_seq"], 4);
    assert_eq!(info["state"]["last_seq"], 4);
    assert_eq!(info["state"]["num_subjects"], 1);
    tokio::time::sleep(Duration::from_millis(250)).await;
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.TTL", b"{}").await;
    assert_eq!(info["state"]["messages"], 0);
    assert_eq!(info["state"]["first_seq"], 5);
    assert_eq!(info["state"]["last_seq"], 4);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_get_merges_user_headers_before_nats_headers() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let create = json!({
        "name": "ORDERS",
        "subjects": ["orders.*"],
        "storage": "memory",
        "allow_direct": true,
    })
    .to_string();
    let _ = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.ORDERS",
        create.as_bytes(),
    )
    .await;
    let user_headers = b"NATS/1.0\r\nX-Test: abc\r\nX-More: 123\r\n\r\n";
    let ack = js_publish_with_headers(&mut client, "orders.a", user_headers, b"one").await;
    assert_eq!(ack["seq"], 1);
    let delete_headers = b"NATS/1.0\r\nKV-Operation: DEL\r\n\r\n";
    let ack = js_publish_with_headers(&mut client, "orders.a", delete_headers, b"two").await;
    assert_eq!(ack["seq"], 2);

    let Frame::Hmsg {
        subject,
        sid,
        headers,
        payload,
        ..
    } = request_with_reply(
        &mut client,
        "$JS.API.DIRECT.GET.ORDERS",
        "_INBOX.js",
        b"{\"seq\":1}",
    )
    .await
    else {
        panic!("expected direct get HMSG");
    };
    assert_eq!(subject, "_INBOX.js");
    assert_eq!(sid, "1");
    assert_eq!(payload, b"one");
    let text = std::str::from_utf8(&headers).unwrap();
    assert!(text.contains("X-Test: abc\r\n"));
    assert!(text.contains("X-More: 123\r\n"));
    assert!(text.contains("Nats-Stream: ORDERS\r\n"));
    assert!(text.contains("Nats-Subject: orders.a\r\n"));
    assert!(text.contains("Nats-Sequence: 1\r\n"));
    assert!(text.contains("Nats-Time-Stamp: "));
    assert!(text.find("X-Test: abc").unwrap() < text.find("Nats-Stream: ORDERS").unwrap());

    let Frame::Hmsg {
        headers, payload, ..
    } = request_with_reply(
        &mut client,
        "$JS.API.DIRECT.GET.ORDERS.orders.a",
        "_INBOX.js",
        b"",
    )
    .await
    else {
        panic!("expected direct get by subject HMSG");
    };
    assert_eq!(payload, b"two");
    let text = std::str::from_utf8(&headers).unwrap();
    assert!(text.contains("KV-Operation: DEL\r\n"));
    assert!(text.contains("Nats-Sequence: 2\r\n"));
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_names_subject_discovery_and_subscribe_without_stream() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    for (name, subjects) in [
        ("ORDERS", json!(["orders.*"])),
        ("AUDIT", json!(["audit.*"])),
        ("EVENTS", json!(["events.>"])),
        ("MULTI", json!(["m.*", "multi.*"])),
    ] {
        let create = json!({
            "name": name,
            "subjects": subjects,
            "storage": "memory",
        })
        .to_string();
        let _ = js_request(
            &mut client,
            &format!("$JS.API.STREAM.CREATE.{name}"),
            create.as_bytes(),
        )
        .await;
    }
    let names = js_request(&mut client, "$JS.API.STREAM.NAMES", b"{}").await;
    assert_eq!(names["total"], 4);
    assert_eq!(
        names["streams"],
        json!(["AUDIT", "EVENTS", "MULTI", "ORDERS"])
    );
    let names = js_request(&mut client, "$JS.API.STREAM.NAMES", b"{\"offset\":10}").await;
    assert_eq!(names["total"], 4);
    assert_eq!(names["offset"], 4);
    assert_eq!(names["streams"], Value::Null);
    let names = js_request(
        &mut client,
        "$JS.API.STREAM.NAMES",
        b"{\"subject\":\"orders.new\"}",
    )
    .await;
    assert_eq!(names["total"], 1);
    assert_eq!(names["offset"], 0);
    assert_eq!(names["limit"], 1024);
    assert_eq!(names["streams"], json!(["ORDERS"]));
    for (subject, expected) in [
        ("audit.new", json!(["AUDIT"])),
        ("events.a.b", json!(["EVENTS"])),
        ("m.x", json!(["MULTI"])),
        ("multi.a", json!(["MULTI"])),
    ] {
        let payload = json!({"subject": subject}).to_string();
        let names = js_request(&mut client, "$JS.API.STREAM.NAMES", payload.as_bytes()).await;
        assert_eq!(names["streams"], expected);
        assert_eq!(names["total"], 1);
    }
    for (payload, total, offset) in [
        ("{\"subject\":\"orders.new.x\"}", 0, 0),
        ("{\"subject\":\"unknown.x\"}", 0, 0),
        ("{\"subject\":\"orders.new\",\"offset\":1}", 1, 1),
    ] {
        let names = js_request(&mut client, "$JS.API.STREAM.NAMES", payload.as_bytes()).await;
        assert_eq!(names["total"], total);
        assert_eq!(names["offset"], offset);
        assert_eq!(names["streams"], Value::Null);
    }
    let error = js_request(
        &mut client,
        "$JS.API.STREAM.NAMES",
        b"{\"subject\":\"orders.new\",\"limit\":1}",
    )
    .await;
    assert_eq!(error["error"]["code"], 400);
    assert_eq!(error["error"]["err_code"], 10025);
    assert_eq!(
        error["error"]["description"],
        "invalid JSON: json: unknown field \"limit\""
    );
    assert_eq!(error["streams"], Value::Null);

    assert_eq!(
        js_request(&mut client, "orders.new", b"hello").await["seq"],
        1
    );
    let config = json!({
        "stream_name": "ORDERS",
        "config": {
            "deliver_subject": "_INBOX.deliver",
            "filter_subject": "orders.new",
            "ack_policy": "explicit",
            "deliver_policy": "all",
        },
    })
    .to_string();
    let created = js_request(
        &mut client,
        "$JS.API.CONSUMER.CREATE.ORDERS",
        config.as_bytes(),
    )
    .await;
    let name = created["name"].as_str().unwrap();
    assert_eq!(name.len(), 8);
    assert!(name.bytes().all(|byte| byte.is_ascii_alphanumeric()));
    client.send_text("SUB _INBOX.deliver 3\r\nPING\r\n").await;
    let Frame::Msg {
        subject,
        sid,
        reply,
        payload,
    } = client.read_frame().await
    else {
        panic!("expected discovered-stream delivery");
    };
    assert_eq!(subject, "orders.new");
    assert_eq!(sid, "3");
    assert_eq!(payload, b"hello");
    let reply = reply.expect("JS ACK reply");
    assert!(reply.starts_with("$JS.ACK.ORDERS."));
    assert_eq!(client.read_frame().await, Frame::Pong);
    send_raw_pub(&mut client, &reply, b"").await;
    client.send_text("PING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_bytes_formula_and_max_bytes_retention() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    async fn create(client: &mut Client, payload: Value) {
        let name = payload["name"].as_str().unwrap().to_owned();
        let _ = js_request(
            client,
            &format!("$JS.API.STREAM.CREATE.{name}"),
            payload.to_string().as_bytes(),
        )
        .await;
    }

    create(
        &mut client,
        json!({"name": "BYTES", "subjects": ["bytes.*"], "storage": "memory"}),
    )
    .await;
    let _ = js_request(&mut client, "bytes.a", b"hello").await;
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.BYTES", b"{}").await;
    assert_eq!(info["state"]["bytes"], 28);
    let headers = b"NATS/1.0\r\nX: y\r\n\r\n";
    let ack = js_publish_with_headers(&mut client, "bytes.a", headers, b"hello").await;
    assert_eq!(ack["seq"], 2);
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.BYTES", b"{}").await;
    assert_eq!(info["state"]["bytes"], 74);
    let _ = js_request(&mut client, "bytes.longer", b"hello").await;
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.BYTES", b"{}").await;
    assert_eq!(info["state"]["bytes"], 107);
    assert_eq!(info["state"]["messages"], 3);

    create(
        &mut client,
        json!({
            "name": "LIMITOLD", "subjects": ["mb.*"], "storage": "memory",
            "max_bytes": 50,
        }),
    )
    .await;
    for index in 1..=4 {
        let ack = js_request(&mut client, "mb.a", format!("hello{index}").as_bytes()).await;
        assert_eq!(ack["seq"], index);
        let info = js_request(&mut client, "$JS.API.STREAM.INFO.LIMITOLD", b"{}").await;
        assert_eq!(info["state"]["messages"], 1);
        assert_eq!(info["state"]["bytes"], 26);
        assert_eq!(info["state"]["first_seq"], index);
        assert_eq!(info["state"]["last_seq"], index);
    }

    create(
        &mut client,
        json!({
            "name": "TOOBIG", "subjects": ["tb.*"], "storage": "memory",
            "max_bytes": 10,
        }),
    )
    .await;
    assert_eq!(js_request(&mut client, "tb.a", b"hello").await["seq"], 1);
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.TOOBIG", b"{}").await;
    assert_eq!(info["state"]["messages"], 0);
    assert_eq!(info["state"]["bytes"], 0);
    assert_eq!(info["state"]["first_seq"], 2);
    assert_eq!(info["state"]["last_seq"], 1);
    assert!(info["state"].get("num_subjects").is_none());

    create(
        &mut client,
        json!({
            "name": "DISCARDNEW", "subjects": ["dn.*"], "storage": "memory",
            "max_bytes": 50, "discard": "new",
        }),
    )
    .await;
    assert_eq!(js_request(&mut client, "dn.a", b"hello1").await["seq"], 1);
    for payload in [b"hello2".as_slice(), b"hello3".as_slice()] {
        let error = js_request(&mut client, "dn.a", payload).await;
        assert_eq!(error["error"]["code"], 503);
        assert_eq!(error["error"]["err_code"], 10077);
        assert_eq!(error["error"]["description"], "maximum bytes exceeded");
        assert_eq!(error["stream"], "DISCARDNEW");
        assert_eq!(error["seq"], 0);
    }
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.DISCARDNEW", b"{}").await;
    assert_eq!(info["state"]["messages"], 1);
    assert_eq!(info["state"]["bytes"], 26);
    assert_eq!(info["state"]["first_seq"], 1);
    assert_eq!(info["state"]["last_seq"], 1);

    create(
        &mut client,
        json!({
            "name": "DNTOOBIG", "subjects": ["dt.*"], "storage": "memory",
            "max_bytes": 10, "discard": "new",
        }),
    )
    .await;
    let error = js_request(&mut client, "dt.a", b"hello").await;
    assert_eq!(error["error"]["code"], 503);
    assert_eq!(error["error"]["err_code"], 10077);
    assert_eq!(error["error"]["description"], "maximum bytes exceeded");
    assert_eq!(error["stream"], "DNTOOBIG");
    assert_eq!(error["seq"], 0);
    let info = js_request(&mut client, "$JS.API.STREAM.INFO.DNTOOBIG", b"{}").await;
    assert_eq!(info["state"]["messages"], 0);
    assert_eq!(info["state"]["bytes"], 0);
    assert_eq!(info["state"]["first_seq"], 0);
    assert_eq!(info["state"]["last_seq"], 0);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kv_ordered_live_watch_receives_updates_after_empty_initial_snapshot() {
    let server = TestServer::with_config(local_js_config(true)).await;
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n\
             SUB _INBOX.js 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let create = json!({
        "name": "KV_CFG",
        "subjects": ["$KV.CFG.>"],
        "storage": "memory",
        "allow_rollup_hdrs": true,
        "allow_msg_ttl": true,
        "deny_delete": true,
        "discard": "new",
        "max_msgs_per_subject": 3,
    })
    .to_string();
    let _ = js_request(
        &mut client,
        "$JS.API.STREAM.CREATE.KV_CFG",
        create.as_bytes(),
    )
    .await;
    let config = json!({
        "stream_name": "KV_CFG",
        "config": {
            "deliver_subject": "_INBOX.live",
            "filter_subject": "$KV.CFG.>",
            "deliver_policy": "last_per_subject",
            "ack_policy": "none",
            "max_deliver": 1,
            "flow_control": true,
            "idle_heartbeat": 5_000_000_000u64,
            "headers_only": false,
        },
    })
    .to_string();
    let created = js_request(
        &mut client,
        "$JS.API.CONSUMER.CREATE.KV_CFG",
        config.as_bytes(),
    )
    .await;
    let name = created["name"].as_str().unwrap();
    assert_eq!(name.len(), 8);
    assert!(name.bytes().all(|byte| byte.is_ascii_alphanumeric()));
    client.send_text("SUB _INBOX.live 3\r\nPING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    let pushed = request_with_reply(&mut client, "$KV.CFG.a", "_INBOX.js", b"v1").await;
    let Frame::Msg {
        subject,
        sid,
        reply,
        payload,
    } = pushed
    else {
        panic!("expected live push delivery");
    };
    assert_eq!(subject, "$KV.CFG.a");
    assert_eq!(sid, "3");
    assert_eq!(payload, b"v1");
    let reply = reply.expect("live ACK reply");
    assert!(reply.starts_with("$JS.ACK.KV_CFG."));
    let Frame::Msg { payload, .. } = client.read_frame().await else {
        panic!("expected PubAck after live delivery");
    };
    assert_eq!(serde_json::from_slice::<Value>(&payload).unwrap()["seq"], 1);

    let pushed = request_with_reply(&mut client, "$KV.CFG.a", "_INBOX.js", b"v2").await;
    let Frame::Msg { sid, payload, .. } = pushed else {
        panic!("expected second live push delivery");
    };
    assert_eq!(sid, "3");
    assert_eq!(payload, b"v2");
    let Frame::Msg { payload, .. } = client.read_frame().await else {
        panic!("expected second PubAck");
    };
    assert_eq!(serde_json::from_slice::<Value>(&payload).unwrap()["seq"], 2);

    let delete_headers = b"NATS/1.0\r\nKV-Operation: DEL\r\n\r\n";
    let pushed =
        request_with_headers(&mut client, "$KV.CFG.a", "_INBOX.js", delete_headers, b"").await;
    let Frame::Hmsg {
        subject,
        sid,
        reply,
        headers,
        payload,
    } = pushed
    else {
        panic!("expected live tombstone delivery");
    };
    assert_eq!(subject, "$KV.CFG.a");
    assert_eq!(sid, "3");
    assert!(reply.is_some());
    assert!(payload.is_empty());
    assert!(
        std::str::from_utf8(&headers)
            .unwrap()
            .contains("KV-Operation: DEL")
    );
    let Frame::Msg { payload, .. } = client.read_frame().await else {
        panic!("expected tombstone PubAck");
    };
    assert_eq!(serde_json::from_slice::<Value>(&payload).unwrap()["seq"], 3);
    server.shutdown().await;
}
