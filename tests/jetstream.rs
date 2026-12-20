mod common;

use std::net::{IpAddr, Ipv4Addr};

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
    let header = format!("PUB {subject} _INBOX.js {}\r\n", payload.len());
    client.send(header.as_bytes()).await;
    client.send(payload).await;
    client.send(b"\r\n").await;
    match client.read_frame().await {
        Frame::Msg {
            subject,
            sid,
            payload,
            ..
        } => {
            assert_eq!(subject, "_INBOX.js");
            assert_eq!(sid, "1");
            serde_json::from_slice(&payload).expect("JetStream JSON response")
        }
        other => panic!("expected JetStream reply, got {other:?}"),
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
