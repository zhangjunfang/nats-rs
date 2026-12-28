mod common;

use common::{Client, Frame, TestServer};
use nats_rs::ServerConfig;
use serde_json::Value;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn local_config() -> ServerConfig {
    ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        server_name: Some("nats-rs-monitor-test".to_owned()),
        http_port: -1,
        ..ServerConfig::default()
    }
}

async fn http_get(addr: SocketAddr, path: &str) -> (u16, HashMap<String, String>, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("HTTP header terminator");
    let header_text = std::str::from_utf8(&response[..split]).unwrap();
    let mut lines = header_text.split("\r\n");
    let status = lines
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let mut headers = HashMap::new();
    for line in lines {
        let (key, value) = line.split_once(':').expect("HTTP header");
        headers.insert(key.to_ascii_lowercase(), value.trim().to_owned());
    }
    (status, headers, response[split + 4..].to_vec())
}

fn as_json(status: u16, headers: &HashMap<String, String>, body: &[u8]) -> Value {
    assert_eq!(status, 200, "body: {}", String::from_utf8_lossy(body));
    assert_eq!(
        headers.get("content-type").map(String::as_str),
        Some("application/json")
    );
    assert_eq!(
        headers
            .get("access-control-allow-origin")
            .map(String::as_str),
        Some("*")
    );
    serde_json::from_slice(body).unwrap()
}

async fn accountz_g_sublist(monitor: SocketAddr) -> Value {
    let (status, headers, body) = http_get(monitor, "/accountz?acc=$G").await;
    let value = as_json(status, &headers, &body);
    assert_eq!(value["account_detail"]["account_name"], "$G");
    value["account_detail"]["sublist_stats"].clone()
}

async fn subsz_json(monitor: SocketAddr, path: &str) -> Value {
    let (status, headers, body) = http_get(monitor, path).await;
    as_json(status, &headers, &body)
}

fn sub_detail(
    cid: u64,
    sid: &str,
    subject: &str,
    msgs: u64,
    max_messages: Option<u64>,
    qgroup: Option<&str>,
) -> Value {
    let mut detail = serde_json::json!({
        "account": "$G", "account_tag": "$G", "cid": cid,
        "msgs": msgs, "sid": sid, "subject": subject,
    });
    if let Some(maximum) = max_messages {
        detail["max"] = serde_json::json!(maximum);
    }
    if let Some(queue) = qgroup {
        detail["qgroup"] = serde_json::json!(queue);
    }
    detail
}

fn internal_g_sub_details() -> Value {
    serde_json::json!([
        sub_detail(4, "1", "$SYS.REQ.ACCOUNT.PING.CONNZ", 0, None, None),
        sub_detail(4, "2", "$SYS.REQ.SERVER.PING.CONNZ", 0, None, None),
        sub_detail(4, "3", "$SYS.REQ.ACCOUNT.PING.STATZ", 0, None, None),
        sub_detail(4, "4", "$SYS.REQ.USER.INFO", 0, None, None),
    ])
}

fn internal_g_sub_details_jetstream() -> Value {
    serde_json::json!([
        sub_detail(4, "1", "$SYS.REQ.ACCOUNT.PING.CONNZ", 0, None, None),
        sub_detail(4, "2", "$SYS.REQ.SERVER.PING.CONNZ", 0, None, None),
        sub_detail(4, "3", "$SYS.REQ.ACCOUNT.PING.STATZ", 0, None, None),
        sub_detail(4, "4", "$SYS.REQ.USER.INFO", 0, None, None),
        sub_detail(4, "5", "$JS.API.>", 0, None, None),
    ])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn health_varz_and_connz_track_live_server_and_client_statistics() {
    let server = TestServer::with_config(local_config()).await;
    let monitor = server.monitor_addr().expect("monitoring listener");
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"protocol\":0,\
             \"name\":\"stats-client\",\"lang\":\"rs\",\"version\":\"0.1\"}\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    client
        .send_text("SUB foo.* 1\r\nSUB bar workers 2\r\nPING\r\n")
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    client.send(b"PUB foo.a 3\r\nabc\r\nPING\r\n").await;
    assert_eq!(
        client.read_frame().await,
        Frame::Msg {
            subject: "foo.a".into(),
            sid: "1".into(),
            reply: None,
            payload: b"abc".to_vec(),
        }
    );
    assert_eq!(client.read_frame().await, Frame::Pong);

    let (status, headers, body) = http_get(monitor, "/healthz").await;
    assert_eq!(status, 200);
    assert_eq!(
        headers.get("content-type").map(String::as_str),
        Some("application/json")
    );
    assert_eq!(
        headers
            .get("access-control-allow-origin")
            .map(String::as_str),
        Some("*")
    );
    assert_eq!(body, b"{\"status\":\"ok\"}");
    assert_eq!(
        as_json(status, &headers, &body),
        serde_json::json!({"status": "ok"})
    );

    let (status, headers, body) = http_get(monitor, "/varz").await;
    let varz = as_json(status, &headers, &body);
    assert_eq!(varz["server_name"], "nats-rs-monitor-test");
    assert_eq!(varz["version"], "2.15.4");
    assert_eq!(varz["proto"], 1);
    assert_eq!(varz["host"], "127.0.0.1");
    assert_eq!(varz["http_host"], "127.0.0.1");
    assert_eq!(varz["http_port"], monitor.port());
    assert_eq!(varz["max_connect_line"], 4096);
    assert_eq!(varz["max_connections"], 65536);
    assert_eq!(varz["max_payload"], 1_048_576);
    assert_eq!(varz["max_pending"], 67_108_864);
    assert_eq!(varz["ping_interval"], 120_000_000_000u64);
    assert_eq!(varz["ping_max"], 2);
    assert_eq!(varz["connections"], 1);
    assert_eq!(varz["total_connections"], 1);
    assert_eq!(varz["subscriptions"], 2);
    assert_eq!(varz["in_msgs"], 1);
    assert_eq!(varz["in_bytes"], 3);
    assert_eq!(varz["in_client_msgs"], 1);
    assert_eq!(varz["in_client_bytes"], 3);
    assert_eq!(varz["out_msgs"], 1);
    assert_eq!(varz["out_bytes"], 3);
    assert_eq!(varz["out_client_msgs"], 1);
    assert_eq!(varz["out_client_bytes"], 3);
    assert_eq!(varz["websocket"], serde_json::json!({}));
    assert_eq!(
        varz["http_req_stats"],
        serde_json::json!({"/healthz": 1, "/varz": 1})
    );
    assert!(varz.get("auth_required").is_none());
    assert!(varz.get("tls_required").is_none());

    let (status, headers, body) = http_get(monitor, "/connz").await;
    let connz = as_json(status, &headers, &body);
    assert_eq!(connz["num_connections"], 1);
    assert_eq!(connz["total"], 1);
    assert_eq!(connz["offset"], 0);
    assert_eq!(connz["limit"], 1024);
    let connection = &connz["connections"][0];
    assert_eq!(connection["kind"], "Client");
    assert_eq!(connection["type"], "nats");
    assert_eq!(connection["ip"], "127.0.0.1");
    assert_eq!(connection["name"], "stats-client");
    assert_eq!(connection["lang"], "rs");
    assert_eq!(connection["version"], "0.1");
    assert_eq!(connection["subscriptions"], 2);
    assert_eq!(connection["in_msgs"], 1);
    assert_eq!(connection["out_msgs"], 1);
    assert_eq!(connection["in_bytes"], 3);
    assert_eq!(connection["out_bytes"], 3);
    assert_eq!(connection["pending_bytes"], 0);
    assert!(connection.get("subscriptions_list").is_none());

    let (status, headers, body) = http_get(monitor, "/connz?subs=1&offset=0&limit=1").await;
    let connz_subs = as_json(status, &headers, &body);
    assert_eq!(connz_subs["offset"], 0);
    assert_eq!(connz_subs["limit"], 1);
    assert_eq!(connz_subs["num_connections"], 1);
    assert_eq!(connz_subs["total"], 1);
    assert_eq!(
        connz_subs["connections"][0]["subscriptions_list"],
        serde_json::json!(["foo.*", "bar"])
    );

    let (status, headers, body) = http_get(monitor, "/varz").await;
    let varz = as_json(status, &headers, &body);
    assert_eq!(
        varz["http_req_stats"],
        serde_json::json!({"/healthz": 1, "/varz": 2, "/connz": 2})
    );

    let (status, _headers, body) = http_get(monitor, "/nope").await;
    assert_eq!(status, 404);
    assert_eq!(body, b"404 page not found\n");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthz_query_validation_and_jetstream_health_errors() {
    let mut config = local_config();
    config.jetstream = true;
    let server = TestServer::with_config(config).await;
    let monitor = server.monitor_addr().expect("monitoring listener");

    let (status, headers, body) = http_get(monitor, "/healthz?js-enabled-only=maybe").await;
    assert_eq!(status, 400);
    assert_eq!(
        headers.get("content-type").map(String::as_str),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "Error decoding boolean for 'js-enabled-only': \
         strconv.ParseBool: parsing \"maybe\": invalid syntax"
    );
    let (status, headers, body) = http_get(monitor, "/healthz?details=maybe").await;
    assert_eq!(status, 400);
    assert_eq!(
        headers.get("content-type").map(String::as_str),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "Error decoding boolean for 'details': \
         strconv.ParseBool: parsing \"maybe\": invalid syntax"
    );

    let (status, headers, body) = http_get(monitor, "/healthz?stream=X").await;
    assert_eq!(status, 400);
    assert_eq!(
        headers.get("content-type").map(String::as_str),
        Some("application/json")
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        serde_json::json!({
            "status": "error",
            "error": "\"account\" must not be empty when checking stream health",
        })
    );
    let (status, _headers, body) = http_get(monitor, "/healthz?stream=X&details=true").await;
    assert_eq!(status, 400);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        serde_json::json!({
            "status": "error",
            "errors": [{
                "type": "BAD_REQUEST",
                "error": "\"account\" must not be empty when checking stream health",
            }],
        })
    );
    let (status, _headers, body) = http_get(monitor, "/healthz?consumer=C&details=true").await;
    assert_eq!(status, 400);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        serde_json::json!({
            "status": "error",
            "errors": [{
                "type": "BAD_REQUEST",
                "error": "\"stream\" must not be empty when checking consumer health",
            }],
        })
    );

    let stream_error = "JetStream stream \"missing\" not found on account \"$G\"";
    let (status, _headers, body) = http_get(monitor, "/healthz?account=$G&stream=missing").await;
    assert_eq!(status, 404);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        serde_json::json!({"status": "unavailable", "error": stream_error})
    );
    let (status, _headers, body) =
        http_get(monitor, "/healthz?account=$G&stream=missing&details=true").await;
    assert_eq!(status, 404);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        serde_json::json!({
            "status": "error",
            "errors": [{
                "type": "STREAM",
                "account": "$G",
                "stream": "missing",
                "error": stream_error,
            }],
        })
    );

    let account_error = "JetStream account \"BAD\" not found";
    let (status, _headers, body) = http_get(monitor, "/healthz?account=BAD").await;
    assert_eq!(status, 404);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        serde_json::json!({"status": "unavailable", "error": account_error})
    );
    let (status, _headers, body) = http_get(monitor, "/healthz?account=BAD&details=true").await;
    assert_eq!(status, 404);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        serde_json::json!({
            "status": "error",
            "errors": [{
                "type": "ACCOUNT",
                "account": "BAD",
                "error": account_error,
            }],
        })
    );

    for path in [
        "/healthz",
        "/healthz?details=1",
        "/healthz?js-enabled=1",
        "/healthz?account=$G",
    ] {
        let (status, headers, body) = http_get(monitor, path).await;
        assert_eq!(status, 200);
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("application/json")
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            serde_json::json!({"status": "ok"})
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn varz_reports_optional_auth_flag_and_http_is_disabled_by_default() {
    let plain = TestServer::with_config(ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        ..ServerConfig::default()
    })
    .await;
    assert!(plain.monitor_addr().is_none());
    plain.shutdown().await;

    let mut config = local_config();
    config.username = Some("monitor-user".into());
    config.password = Some("monitor-pass".into());
    let server = TestServer::with_config(config).await;
    let monitor = server.monitor_addr().expect("monitoring listener");
    let (status, headers, body) = http_get(monitor, "/varz").await;
    let varz = as_json(status, &headers, &body);
    assert_eq!(varz["auth_required"], true);
    assert_eq!(varz["connections"], 0);
    assert!(varz.get("tls_required").is_none());
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn topology_monitoring_endpoints_report_empty_single_node_skeletons() {
    let server = TestServer::with_config(local_config()).await;
    let monitor = server.monitor_addr().expect("monitoring listener");

    let (status, headers, body) = http_get(monitor, "/routez").await;
    let routez = as_json(status, &headers, &body);
    assert_eq!(routez["server_name"], "nats-rs-monitor-test");
    assert_eq!(routez["num_routes"], 0);
    assert_eq!(routez["routes"], serde_json::json!([]));
    assert!(
        routez["server_id"]
            .as_str()
            .is_some_and(|value| !value.is_empty())
    );
    assert!(
        routez["now"]
            .as_str()
            .is_some_and(|value| value.ends_with('Z'))
    );
    for path in ["/routez?subs=1", "/routez?route=1"] {
        let (status, headers, body) = http_get(monitor, path).await;
        let value = as_json(status, &headers, &body);
        assert_eq!(value["num_routes"], 0);
        assert_eq!(value["routes"], serde_json::json!([]));
    }

    let (status, headers, body) = http_get(monitor, "/gatewayz").await;
    let gatewayz = as_json(status, &headers, &body);
    assert_eq!(gatewayz.as_object().unwrap().len(), 4);
    assert_eq!(gatewayz["outbound_gateways"], serde_json::json!({}));
    assert_eq!(gatewayz["inbound_gateways"], serde_json::json!({}));
    assert!(gatewayz.get("server_name").is_none());
    assert!(
        gatewayz["server_id"]
            .as_str()
            .is_some_and(|value| !value.is_empty())
    );
    assert!(
        gatewayz["now"]
            .as_str()
            .is_some_and(|value| value.ends_with('Z'))
    );
    let (status, headers, body) = http_get(monitor, "/gatewayz?accs=1").await;
    let value = as_json(status, &headers, &body);
    assert_eq!(value["outbound_gateways"], serde_json::json!({}));
    assert_eq!(value["inbound_gateways"], serde_json::json!({}));

    let (status, headers, body) = http_get(monitor, "/leafz").await;
    let leafz = as_json(status, &headers, &body);
    assert_eq!(leafz.as_object().unwrap().len(), 4);
    assert_eq!(leafz["leafnodes"], 0);
    assert_eq!(leafz["leafs"], serde_json::json!([]));
    assert!(leafz.get("server_name").is_none());
    assert!(
        leafz["server_id"]
            .as_str()
            .is_some_and(|value| !value.is_empty())
    );
    assert!(
        leafz["now"]
            .as_str()
            .is_some_and(|value| value.ends_with('Z'))
    );
    let (status, headers, body) = http_get(monitor, "/leafz?subs=1").await;
    let value = as_json(status, &headers, &body);
    assert_eq!(value["leafnodes"], 0);
    assert_eq!(value["leafs"], serde_json::json!([]));

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accountz_default_list_unknown_account_and_sys_detail_not_implemented() {
    let server = TestServer::with_config(local_config()).await;
    let monitor = server.monitor_addr().expect("monitoring listener");
    let (mut client, _info) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text("CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\nPING\r\n")
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    client.send(b"PUB accountz.check 2\r\nok\r\n").await;
    client.send_text("PING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    for path in ["/accountz", "/accountz?include_unused=true"] {
        let (status, headers, body) = http_get(monitor, path).await;
        let value = as_json(status, &headers, &body);
        assert_eq!(value["system_account"], "$SYS");
        let accounts = value["accounts"].as_array().unwrap();
        assert_eq!(accounts.len(), 2);
        assert!(accounts.contains(&serde_json::json!("$SYS")));
        assert!(accounts.contains(&serde_json::json!("$G")));
        assert!(value["server_id"].as_str().is_some_and(|id| !id.is_empty()));
        assert!(value["now"].as_str().is_some_and(|now| now.ends_with('Z')));
    }

    let (status, headers, body) = http_get(monitor, "/accountz?acc=BAD").await;
    assert_eq!(status, 400);
    assert_eq!(
        headers.get("content-type").map(String::as_str),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "Account BAD does not exist"
    );
    let (status, headers, body) = http_get(monitor, "/accountz?acc=$G").await;
    let value = as_json(status, &headers, &body);
    let detail = &value["account_detail"];
    assert_eq!(detail["client_connections"], 1);
    assert_eq!(detail["subscriptions"], 4);
    assert_eq!(
        detail["sublist_stats"],
        serde_json::json!({
            "num_subscriptions": 4, "num_cache": 1, "num_inserts": 4,
            "num_removes": 0, "num_matches": 1, "cache_hit_rate": 0,
            "max_fanout": 0, "avg_fanout": 0,
        })
    );
    for path in ["/accountz?acc=$SYS"] {
        let (status, headers, body) = http_get(monitor, path).await;
        assert_eq!(status, 501);
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("text/plain; charset=utf-8")
        );
        assert_eq!(
            String::from_utf8(body).unwrap(),
            "account detail is not supported"
        );
    }
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accountz_g_detail_counts_subscribed_client_before_any_publish() {
    let server = TestServer::with_config(local_config()).await;
    let monitor = server.monitor_addr().expect("monitoring listener");
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\nSUB foo 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let (status, headers, body) = http_get(monitor, "/accountz?acc=$G").await;
    let value = as_json(status, &headers, &body);
    let detail = &value["account_detail"];
    assert_eq!(detail["client_connections"], 1);
    assert_eq!(detail["subscriptions"], 5);
    assert_eq!(
        detail["sublist_stats"],
        serde_json::json!({
            "num_subscriptions": 5, "num_cache": 0, "num_inserts": 5,
            "num_removes": 0, "num_matches": 0, "cache_hit_rate": 0,
            "max_fanout": 0, "avg_fanout": 0,
        })
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accountz_g_detail_tracks_publish_l1_cache_hits_and_removals() {
    let server = TestServer::with_config(local_config()).await;
    let monitor = server.monitor_addr().expect("monitoring listener");
    let (mut subscriber, _) = Client::connect_and_read_info(server.addr()).await;
    subscriber
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\nSUB foo 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(subscriber.read_frame().await, Frame::Pong);
    assert_eq!(
        accountz_g_sublist(monitor).await,
        serde_json::json!({
            "num_subscriptions": 5, "num_cache": 0, "num_inserts": 5,
            "num_removes": 0, "num_matches": 0, "cache_hit_rate": 0,
            "max_fanout": 0, "avg_fanout": 0,
        })
    );

    // First publish misses the sublist cache and populates one result set.
    subscriber.send(b"PUB foo 1\r\nx\r\nPING\r\n").await;
    assert_eq!(
        subscriber.read_frame().await,
        Frame::Msg {
            subject: "foo".into(),
            sid: "1".into(),
            reply: None,
            payload: b"x".to_vec(),
        }
    );
    assert_eq!(subscriber.read_frame().await, Frame::Pong);
    let once = serde_json::json!({
        "num_subscriptions": 5, "num_cache": 1, "num_inserts": 5,
        "num_removes": 0, "num_matches": 1, "cache_hit_rate": 0,
        "max_fanout": 1, "avg_fanout": 1,
    });
    assert_eq!(accountz_g_sublist(monitor).await, once);

    // A repeat publish from the same client hits its client-local L1 result
    // cache and never calls Account.sl.Match, so account counters stay put.
    subscriber.send(b"PUB foo 1\r\ny\r\nPING\r\n").await;
    assert!(matches!(subscriber.read_frame().await, Frame::Msg { .. }));
    assert_eq!(subscriber.read_frame().await, Frame::Pong);
    assert_eq!(accountz_g_sublist(monitor).await, once);

    // A second client has its own L1 map; its first publish calls the account
    // sublist and hits the shared cache entry created above.
    let (mut publisher, _) = Client::connect_and_read_info(server.addr()).await;
    publisher
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\nPUB foo 1\r\nz\r\nPING\r\n",
        )
        .await;
    assert_eq!(publisher.read_frame().await, Frame::Pong);
    assert!(matches!(subscriber.read_frame().await, Frame::Msg { .. }));
    assert_eq!(
        accountz_g_sublist(monitor).await,
        serde_json::json!({
            "num_subscriptions": 5, "num_cache": 1, "num_inserts": 5,
            "num_removes": 0, "num_matches": 2, "cache_hit_rate": 0.5,
            "max_fanout": 1, "avg_fanout": 1,
        })
    );

    // A valid no-interest publish counts as a miss and caches an empty result.
    // The extra empty cache entry lowers average fanout but not max fanout.
    publisher.send(b"PUB bar 1\r\nq\r\nPING\r\n").await;
    assert_eq!(publisher.read_frame().await, Frame::Pong);
    assert_eq!(
        accountz_g_sublist(monitor).await,
        serde_json::json!({
            "num_subscriptions": 5, "num_cache": 2, "num_inserts": 5,
            "num_removes": 0, "num_matches": 3,
            "cache_hit_rate": 1.0 / 3.0,
            "max_fanout": 1, "avg_fanout": 0.5,
        })
    );

    // Subscribing bumps genid and refreshes cached results covered by the new
    // literal filter, so cached bar now fans out to one subscriber.
    publisher.send_text("SUB bar 1\r\nPING\r\n").await;
    assert_eq!(publisher.read_frame().await, Frame::Pong);
    assert_eq!(
        accountz_g_sublist(monitor).await,
        serde_json::json!({
            "num_subscriptions": 6, "num_cache": 2, "num_inserts": 6,
            "num_removes": 0, "num_matches": 3,
            "cache_hit_rate": 1.0 / 3.0,
            "max_fanout": 1, "avg_fanout": 1,
        })
    );

    // The old subscriber's L1 is stale after the insert; its next publish
    // calls Account.sl.Match again and counts as a cache hit.
    subscriber.send(b"PUB foo 1\r\nw\r\nPING\r\n").await;
    assert!(matches!(subscriber.read_frame().await, Frame::Msg { .. }));
    assert_eq!(subscriber.read_frame().await, Frame::Pong);
    assert_eq!(
        accountz_g_sublist(monitor).await,
        serde_json::json!({
            "num_subscriptions": 6, "num_cache": 2, "num_inserts": 6,
            "num_removes": 0, "num_matches": 4, "cache_hit_rate": 0.5,
            "max_fanout": 1, "avg_fanout": 1,
        })
    );

    // Literal UNSUB removes the subscription and invalidates exactly its
    // literal cache key (foo stays cached).
    publisher.send_text("UNSUB 1\r\nPING\r\n").await;
    assert_eq!(publisher.read_frame().await, Frame::Pong);
    assert_eq!(
        accountz_g_sublist(monitor).await,
        serde_json::json!({
            "num_subscriptions": 5, "num_cache": 1, "num_inserts": 6,
            "num_removes": 1, "num_matches": 4, "cache_hit_rate": 0.5,
            "max_fanout": 1, "avg_fanout": 1,
        })
    );

    // On disconnect upstream uses RemoveBatch: every cache key is discarded
    // (including entries for other clients) and genid advances once.
    drop(subscriber);
    let mut final_stats = Value::Null;
    for _ in 0..50 {
        let (status, headers, body) = http_get(monitor, "/accountz?acc=$G").await;
        let value = as_json(status, &headers, &body);
        if value["account_detail"]["client_connections"] == 1 {
            final_stats = value["account_detail"]["sublist_stats"].clone();
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        final_stats,
        serde_json::json!({
            "num_subscriptions": 4, "num_cache": 0, "num_inserts": 6,
            "num_removes": 2, "num_matches": 4, "cache_hit_rate": 0.5,
            "max_fanout": 0, "avg_fanout": 0,
        })
    );
    drop(publisher);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subsz_pristine_aggregates_query_validation_and_g_details() {
    let server = TestServer::with_config(local_config()).await;
    let monitor = server.monitor_addr().expect("monitoring listener");

    let value = subsz_json(monitor, "/subsz").await;
    assert_eq!(value["num_subscriptions"], 60);
    assert_eq!(value["num_cache"], 4);
    assert_eq!(value["num_inserts"], 60);
    assert_eq!(value["num_removes"], 0);
    assert_eq!(value["num_matches"], 5);
    assert_eq!(value["cache_hit_rate"], serde_json::json!(0.2));
    assert_eq!(value["max_fanout"], 1);
    assert_eq!(value["avg_fanout"], serde_json::json!(0.75));
    assert_eq!(value["total"], 0);
    assert_eq!(value["offset"], 0);
    assert_eq!(value["limit"], 1024);
    assert!(value.get("subscriptions_list").is_none());
    assert!(value["now"].as_str().is_some_and(|now| now.ends_with('Z')));
    assert!(value["server_id"].as_str().is_some_and(|id| !id.is_empty()));

    let g = subsz_json(monitor, "/subsz?acc=$G").await;
    assert_eq!(g["num_subscriptions"], 4);
    assert_eq!(g["num_cache"], 0);
    assert_eq!(g["num_inserts"], 4);
    assert_eq!(g["num_removes"], 0);
    assert_eq!(g["num_matches"], 0);
    assert_eq!(g["cache_hit_rate"], 0);
    assert_eq!(g["max_fanout"], 0);
    assert_eq!(g["avg_fanout"], 0);
    assert_eq!(g["total"], 0);

    let sys = subsz_json(monitor, "/subsz?acc=$SYS").await;
    assert_eq!(sys["num_subscriptions"], 56);
    assert_eq!(sys["num_cache"], 4);
    assert_eq!(sys["num_inserts"], 56);
    assert_eq!(sys["num_matches"], 5);
    assert_eq!(sys["cache_hit_rate"], serde_json::json!(0.2));
    assert_eq!(sys["max_fanout"], 1);
    assert_eq!(sys["avg_fanout"], serde_json::json!(0.75));

    let details = subsz_json(monitor, "/subsz?subs=1&acc=$G").await;
    assert_eq!(details["total"], 4);
    assert_eq!(details["subscriptions_list"], internal_g_sub_details());
    let filtered_miss = subsz_json(monitor, "/subsz?subs=1&acc=$G&test=foo").await;
    assert_eq!(filtered_miss["total"], 0);
    assert!(filtered_miss.get("subscriptions_list").is_none());

    let unknown = subsz_json(monitor, "/subsz?subs=1&acc=BAD&offset=3&limit=2").await;
    for key in [
        "num_subscriptions",
        "num_cache",
        "num_inserts",
        "num_removes",
        "num_matches",
        "cache_hit_rate",
        "max_fanout",
        "avg_fanout",
        "total",
    ] {
        assert_eq!(unknown[key], 0, "{key}");
    }
    assert_eq!(unknown["offset"], 3);
    assert_eq!(unknown["limit"], 2);
    assert!(unknown.get("subscriptions_list").is_none());

    let clipped = subsz_json(monitor, "/subsz?acc=$G&offset=-3&limit=0").await;
    assert_eq!(clipped["offset"], 0);
    assert_eq!(clipped["limit"], 1024);
    assert_eq!(clipped["num_subscriptions"], 4);
    let empty_params = subsz_json(monitor, "/subsz?subs=&offset=&limit=&acc=$G").await;
    assert_eq!(empty_params["offset"], 0);
    assert_eq!(empty_params["limit"], 1024);
    assert_eq!(empty_params["num_subscriptions"], 4);
    let positive_offset = subsz_json(monitor, "/subsz?acc=$G&offset=7&limit=-2").await;
    assert_eq!(positive_offset["offset"], 7);
    assert_eq!(positive_offset["limit"], 1024);
    let valid_test = subsz_json(monitor, "/subsz?test=foo&acc=$G").await;
    assert_eq!(valid_test["total"], 0);
    assert_eq!(valid_test["num_subscriptions"], 4);

    for (path, expected) in [
        (
            "/subsz?subs=maybe&acc=$G",
            "Error decoding boolean for 'subs': strconv.ParseBool: parsing \"maybe\": invalid syntax",
        ),
        (
            "/subsz?offset=maybe&acc=$G",
            "Error decoding int for 'offset': strconv.Atoi: parsing \"maybe\": invalid syntax",
        ),
        (
            "/subsz?limit=maybe&acc=$G",
            "Error decoding int for 'limit': strconv.Atoi: parsing \"maybe\": invalid syntax",
        ),
        (
            "/subsz?limit=999999999999999999999999&acc=$G",
            "Error decoding int for 'limit': strconv.Atoi: parsing \"999999999999999999999999\": value out of range",
        ),
        (
            "/subsz?test=foo.*&acc=$G",
            "invalid test subject, must be valid publish subject: foo.*",
        ),
        (
            "/subsz?test=foo..bar&acc=$G",
            "invalid test subject, must be valid publish subject: foo..bar",
        ),
    ] {
        let (status, headers, body) = http_get(monitor, path).await;
        assert_eq!(status, 400, "{path}");
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("text/plain; charset=utf-8")
        );
        assert_eq!(String::from_utf8(body).unwrap(), expected, "{path}");
    }

    let varz = as_json_from_path(monitor, "/varz").await;
    // 1 aggregate + G + SYS + details + filtered + unknown + clipped + empty
    // params + positive offset + valid test + 6 validation failures = 16.
    assert_eq!(varz["http_req_stats"]["/subsz"], 16);
    server.shutdown().await;
}

async fn as_json_from_path(monitor: SocketAddr, path: &str) -> Value {
    let (status, headers, body) = http_get(monitor, path).await;
    as_json(status, &headers, &body)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subsz_g_tracks_live_subscriptions_messages_filters_and_removals() {
    let server = TestServer::with_config(local_config()).await;
    let monitor = server.monitor_addr().expect("monitoring listener");
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\n\
             SUB foo 1\r\nSUB foo 2\r\nSUB foo 10\r\nSUB bar.* 3\r\nSUB work q1 4\r\n\
             UNSUB 1 2\r\nUNSUB 2 5\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    let client_details = [
        sub_detail(5, "1", "foo", 0, Some(2), None),
        sub_detail(5, "10", "foo", 0, None, None),
        sub_detail(5, "2", "foo", 0, Some(5), None),
        sub_detail(5, "3", "bar.*", 0, None, None),
        sub_detail(5, "4", "work", 0, None, Some("q1")),
    ];
    let mut expected_details = internal_g_sub_details().as_array().unwrap().clone();
    expected_details.extend(client_details.iter().cloned());
    let details = subsz_json(monitor, "/subsz?subs=1&acc=$G").await;
    assert_eq!(details["total"], 9);
    assert_eq!(details["num_subscriptions"], 9);
    assert_eq!(details["num_inserts"], 9);
    assert_eq!(details["num_matches"], 0);
    assert_eq!(
        details["subscriptions_list"],
        Value::Array(expected_details)
    );
    assert_eq!(details["subscriptions_list"][8]["qgroup"], "q1");
    assert_eq!(details["subscriptions_list"][4]["max"], 2);

    let test_foo = subsz_json(monitor, "/subsz?subs=1&acc=$G&test=foo").await;
    let sids: Vec<&str> = test_foo["subscriptions_list"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["sid"].as_str().unwrap())
        .collect();
    assert_eq!(sids, vec!["1", "10", "2"]);
    assert_eq!(test_foo["total"], 3);
    let bar_x = subsz_json(monitor, "/subsz?subs=1&acc=$G&test=bar.x").await;
    assert_eq!(bar_x["total"], 1);
    assert_eq!(bar_x["subscriptions_list"][0]["subject"], "bar.*");
    let work_q = subsz_json(monitor, "/subsz?subs=1&acc=$G&test=work").await;
    assert_eq!(work_q["total"], 1);
    assert_eq!(work_q["subscriptions_list"][0]["qgroup"], "q1");
    let no_match = subsz_json(monitor, "/subsz?subs=1&acc=$G&test=nomatch").await;
    assert_eq!(no_match["total"], 0);
    assert!(no_match.get("subscriptions_list").is_none());

    let page = subsz_json(monitor, "/subsz?subs=1&acc=$G&offset=4&limit=2").await;
    assert_eq!(page["offset"], 4);
    assert_eq!(page["limit"], 2);
    assert_eq!(page["total"], 9);
    assert_eq!(
        page["subscriptions_list"],
        serde_json::json!([client_details[0], client_details[1]])
    );
    let internal_page = subsz_json(monitor, "/subsz?subs=1&acc=$G&offset=1&limit=2").await;
    assert_eq!(
        internal_page["subscriptions_list"],
        serde_json::json!([internal_g_sub_details()[1], internal_g_sub_details()[2]])
    );
    let past_end = subsz_json(monitor, "/subsz?subs=1&acc=$G&offset=99&limit=2").await;
    assert_eq!(past_end["total"], 9);
    assert_eq!(past_end["offset"], 99);
    assert_eq!(past_end["limit"], 2);
    assert!(past_end.get("subscriptions_list").is_none());
    let defaults = subsz_json(monitor, "/subsz?subs=1&acc=$G&offset=-5&limit=-1").await;
    assert_eq!(defaults["offset"], 0);
    assert_eq!(defaults["limit"], 1024);
    assert_eq!(defaults["subscriptions_list"].as_array().unwrap().len(), 9);
    let encoded = subsz_json(monitor, "/subsz?subs=1&acc=$G&test=bar%2Ex").await;
    assert_eq!(encoded["total"], 1);
    let unknown = subsz_json(monitor, "/subsz?subs=1&acc=BAD").await;
    assert_eq!(unknown["num_subscriptions"], 0);
    assert_eq!(unknown["total"], 0);

    // First foo publish: cache miss, cache["foo"] fanout 3 (queue work not
    // matched), all three plain foo subscriptions receive one message.
    client.send(b"PUB foo 1\r\nx\r\nPING\r\n").await;
    for _ in 0..3 {
        assert!(matches!(client.read_frame().await, Frame::Msg { .. }));
    }
    assert_eq!(client.read_frame().await, Frame::Pong);
    let first = subsz_json(monitor, "/subsz?subs=1&acc=$G").await;
    assert_eq!(first["num_subscriptions"], 9);
    assert_eq!(first["num_cache"], 1);
    assert_eq!(first["num_matches"], 1);
    assert_eq!(first["max_fanout"], 3);
    assert_eq!(first["avg_fanout"], 3);
    assert_eq!(first["cache_hit_rate"], 0);
    assert_eq!(first["subscriptions_list"][4]["msgs"], 1);
    assert_eq!(first["subscriptions_list"][5]["msgs"], 1);
    assert_eq!(first["subscriptions_list"][6]["msgs"], 1);
    assert_eq!(first["subscriptions_list"][7]["msgs"], 0);
    assert_eq!(first["subscriptions_list"][8]["msgs"], 0);
    assert_eq!(first["subscriptions_list"][8]["qgroup"], "q1");

    // Second foo publish hits the client's L1 (matches stay 1), sid1 reaches
    // max 2 and is auto-unsubscribed; its literal cache key is invalidated.
    client.send(b"PUB foo 1\r\ny\r\nPING\r\n").await;
    for _ in 0..3 {
        assert!(matches!(client.read_frame().await, Frame::Msg { .. }));
    }
    assert_eq!(client.read_frame().await, Frame::Pong);
    let second = subsz_json(monitor, "/subsz?subs=1&acc=$G").await;
    assert_eq!(second["num_subscriptions"], 8);
    assert_eq!(second["num_inserts"], 9);
    assert_eq!(second["num_removes"], 1);
    assert_eq!(second["num_matches"], 1);
    assert_eq!(second["num_cache"], 0);
    assert_eq!(second["max_fanout"], 0);
    assert_eq!(second["avg_fanout"], 0);
    assert_eq!(second["total"], 8);
    let second_sids: Vec<&str> = second["subscriptions_list"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["sid"].as_str().unwrap())
        .collect();
    assert_eq!(second_sids, vec!["1", "2", "3", "4", "10", "2", "3", "4"]);
    assert_eq!(second["subscriptions_list"][4]["msgs"], 2);
    assert_eq!(second["subscriptions_list"][5]["msgs"], 2);

    // A wildcard subscription receives bar.x; the new subject caches fanout 1.
    client.send(b"PUB bar.x 1\r\nz\r\nPING\r\n").await;
    assert!(matches!(client.read_frame().await, Frame::Msg { .. }));
    assert_eq!(client.read_frame().await, Frame::Pong);
    let bar = subsz_json(monitor, "/subsz?subs=1&acc=$G").await;
    assert_eq!(bar["num_subscriptions"], 8);
    assert_eq!(bar["num_removes"], 1);
    assert_eq!(bar["num_matches"], 2);
    assert_eq!(bar["num_cache"], 1);
    assert_eq!(bar["cache_hit_rate"], 0);
    assert_eq!(bar["max_fanout"], 1);
    assert_eq!(bar["avg_fanout"], 1);
    assert_eq!(bar["subscriptions_list"][6]["msgs"], 1);
    let filtered = subsz_json(monitor, "/subsz?subs=1&acc=$G&test=bar.x").await;
    assert_eq!(filtered["total"], 1);
    assert_eq!(filtered["subscriptions_list"][0]["subject"], "bar.*");
    assert_eq!(filtered["subscriptions_list"][0]["msgs"], 1);

    // max greater than already delivered stays as a listed subscription.
    client.send_text("UNSUB 10 100\r\nPING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let page_after_max = subsz_json(monitor, "/subsz?subs=1&acc=$G&offset=4&limit=10").await;
    assert_eq!(page_after_max["total"], 8);
    assert_eq!(page_after_max["offset"], 4);
    assert_eq!(page_after_max["limit"], 10);
    let remaining = page_after_max["subscriptions_list"].as_array().unwrap();
    assert_eq!(remaining.len(), 4);
    assert_eq!(remaining[0]["sid"], "10");
    assert_eq!(remaining[0]["max"], 100);
    assert_eq!(remaining[0]["msgs"], 2);
    assert_eq!(remaining[1]["sid"], "2");
    assert_eq!(remaining[1]["max"], 5);
    assert_eq!(remaining[2]["subject"], "bar.*");
    assert_eq!(remaining[2]["msgs"], 1);
    assert_eq!(remaining[3]["subject"], "work");
    assert_eq!(remaining[3]["qgroup"], "q1");
    assert_eq!(remaining[3]["msgs"], 0);

    // Disconnect RemoveBatch removes the remaining four client subscriptions
    // (five total removals) and clears the entire $G front cache.
    drop(client);
    let mut final_stats = Value::Null;
    for _ in 0..50 {
        let value = subsz_json(monitor, "/subsz?acc=$G").await;
        if value["num_subscriptions"] == 4 {
            final_stats = value;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(final_stats["num_subscriptions"], 4);
    assert_eq!(final_stats["num_cache"], 0);
    assert_eq!(final_stats["num_inserts"], 9);
    assert_eq!(final_stats["num_removes"], 5);
    assert_eq!(final_stats["num_matches"], 2);
    assert_eq!(final_stats["cache_hit_rate"], 0);
    assert_eq!(final_stats["max_fanout"], 0);
    assert_eq!(final_stats["avg_fanout"], 0);
    assert_eq!(final_stats["total"], 0);
    let final_details = subsz_json(monitor, "/subsz?subs=1&acc=$G").await;
    assert_eq!(final_details["total"], 4);
    assert_eq!(
        final_details["subscriptions_list"],
        internal_g_sub_details()
    );

    // Explicit unsupported states: candidate returns 501 where reference is
    // dynamic/aggregated beyond the declared S37 subset.
    for path in [
        "/subsz",
        "/subsz?acc=$SYS",
        "/subsz?subs=1",
        "/subsz?subs=1&acc=$SYS",
    ] {
        let (status, headers, body) = http_get(monitor, path).await;
        assert_eq!(status, 501, "{path}");
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("text/plain; charset=utf-8")
        );
        assert_eq!(
            String::from_utf8(body).unwrap(),
            "subsz is not supported in this state"
        );
    }
    // A non-matching account still returns the upstream zero projection.
    let unknown_after_activity = subsz_json(monitor, "/subsz?acc=BAD").await;
    assert_eq!(unknown_after_activity["num_subscriptions"], 0);
    assert_eq!(unknown_after_activity["total"], 0);

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsz_disabled_projection_query_validation_and_error_order() {
    let server = TestServer::with_config(local_config()).await;
    let monitor = server.monitor_addr().expect("monitoring listener");
    let expected = serde_json::json!({
        "server_id": "<server_id>",
        "now": "<now>",
        "memory": 0,
        "storage": 0,
        "reserved_memory": 0,
        "reserved_storage": 0,
        "accounts": 0,
        "ha_assets": 0,
        "api": {"total": 0, "errors": 0, "level": 0},
        "disabled": true,
        "config": {"max_memory": 0, "max_storage": 0},
        "streams": 0,
        "consumers": 0,
        "messages": 0,
        "bytes": 0,
        "total": 0,
    });
    for path in [
        "/jsz",
        "/jsz?accounts=1&streams=1&consumers=1&direct-consumers=1&config=1&offset=-2&limit=-1&leader-only=0&raft=1&stream-leader-only=1",
        "/jsz?accounts=&offset=&limit=&leader-only=",
        "/jsz?acc=$G",
        "/jsz?acc=NOPE",
        "/jsz?acc=$SYS",
        "/jsz?leader-only=false",
        "/jsz?raft=TRUE&stream-leader-only=0",
    ] {
        let (status, headers, body) = http_get(monitor, path).await;
        let mut value = as_json(status, &headers, &body);
        assert!(value["server_id"].as_str().is_some_and(|id| !id.is_empty()));
        assert!(value["now"].as_str().is_some_and(|now| now.ends_with('Z')));
        value["server_id"] = serde_json::json!("<server_id>");
        value["now"] = serde_json::json!("<now>");
        assert_eq!(value, expected, "{path}");
    }

    let bool_error = |key: &str| {
        format!(
            "Error decoding boolean for '{key}': strconv.ParseBool: parsing \"maybe\": invalid syntax"
        )
    };
    let int_error = |key: &str| {
        format!("Error decoding int for '{key}': strconv.Atoi: parsing \"maybe\": invalid syntax")
    };
    let cases = vec![
        ("/jsz?accounts=maybe".to_owned(), bool_error("accounts")),
        ("/jsz?streams=maybe".to_owned(), bool_error("streams")),
        ("/jsz?consumers=maybe".to_owned(), bool_error("consumers")),
        (
            "/jsz?direct-consumers=maybe".to_owned(),
            bool_error("direct-consumers"),
        ),
        ("/jsz?config=maybe".to_owned(), bool_error("config")),
        ("/jsz?offset=maybe".to_owned(), int_error("offset")),
        ("/jsz?limit=maybe".to_owned(), int_error("limit")),
        (
            "/jsz?leader-only=maybe".to_owned(),
            bool_error("leader-only"),
        ),
        ("/jsz?raft=maybe".to_owned(), bool_error("raft")),
        (
            "/jsz?stream-leader-only=maybe".to_owned(),
            bool_error("stream-leader-only"),
        ),
        (
            "/jsz?limit=999999999999999999999999".to_owned(),
            "Error decoding int for 'limit': strconv.Atoi: parsing \"999999999999999999999999\": value out of range".to_owned(),
        ),
        (
            "/jsz?accounts=maybe&offset=maybe".to_owned(),
            bool_error("accounts"),
        ),
        (
            "/jsz?raft=maybe&stream-leader-only=maybe".to_owned(),
            bool_error("raft"),
        ),
        (
            "/jsz?leader-only=1".to_owned(),
            "filtered response: not leader".to_owned(),
        ),
        (
            "/jsz?leader-only=true".to_owned(),
            "filtered response: not leader".to_owned(),
        ),
    ];
    for (path, expected_text) in cases {
        let (status, headers, body) = http_get(monitor, &path).await;
        assert_eq!(status, 400, "{path}");
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("text/plain; charset=utf-8"),
            "{path}"
        );
        assert_eq!(String::from_utf8(body).unwrap(), expected_text, "{path}");
    }
    // 8 valid + 15 error/leader-only requests, all counted before decoding.
    let varz = as_json_from_path(monitor, "/varz").await;
    assert_eq!(varz["http_req_stats"]["/jsz"], 23);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsz_enabled_pristine_projection_option_rules_and_unsupported_states() {
    let mut config = local_config();
    config.jetstream = true;
    config.store_dir = Some(std::env::temp_dir().join("nats-rs-monitor-store"));
    config.jetstream_max_memory = Some(123_456_789);
    config.jetstream_max_storage = Some(987_654_321);
    let expected_store_dir = config
        .store_dir
        .as_ref()
        .expect("test store_dir")
        .join("jetstream")
        .to_string_lossy()
        .into_owned();
    let server = TestServer::with_config(config).await;
    let monitor = server.monitor_addr().expect("monitoring listener");
    let expected = serde_json::json!({
        "server_id": "<server_id>",
        "now": "<now>",
        "memory": 0,
        "storage": 0,
        "reserved_memory": 0,
        "reserved_storage": 0,
        "accounts": 1,
        "ha_assets": 0,
        "api": {"total": 0, "errors": 0, "level": 5},
        "config": {
            "max_memory": 123_456_789,
            "max_storage": 987_654_321,
            "store_dir": expected_store_dir,
            "compress_ok": true,
            "strict": true,
            "sync_interval": 120_000_000_000u64,
        },
        "limits": {"default_max_consumers": 1000},
        "streams": 0,
        "consumers": 0,
        "messages": 0,
        "bytes": 0,
        "total": 1,
    });
    let account_detail = serde_json::json!([{
        "name": "$G",
        "id": "$G",
        "memory": 0,
        "storage": 0,
        "reserved_memory": u64::MAX,
        "reserved_storage": u64::MAX,
        "accounts": 0,
        "ha_assets": 0,
        "api": {"total": 0, "errors": 0, "level": 0},
    }]);
    for (path, expect_account_details) in [
        ("/jsz", false),
        ("/jsz?accounts=1&streams=1&consumers=1", true),
        ("/jsz?streams=1", true),
        ("/jsz?consumers=1", true),
        ("/jsz?direct-consumers=1", false),
        ("/jsz?acc=$G&leader-only=1", true),
        ("/jsz?acc=NOPE", false),
        ("/jsz?acc=NOPE&accounts=1", true),
        ("/jsz?accounts=1&offset=1&limit=1", false),
        ("/jsz?accounts=1&offset=-2&limit=-1", true),
    ] {
        let (status, headers, body) = http_get(monitor, path).await;
        let mut value = as_json(status, &headers, &body);
        assert!(value["server_id"].as_str().is_some_and(|id| !id.is_empty()));
        assert!(value["now"].as_str().is_some_and(|now| now.ends_with('Z')));
        value["server_id"] = serde_json::json!("<server_id>");
        value["now"] = serde_json::json!("<now>");
        let mut wanted = expected.clone();
        if expect_account_details {
            wanted["account_details"] = account_detail.clone();
        }
        assert_eq!(value, wanted, "{path}");
    }
    let (status, _headers, body) = http_get(monitor, "/jsz?accounts=maybe").await;
    assert_eq!(status, 400);
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "Error decoding boolean for 'accounts': strconv.ParseBool: parsing \"maybe\": invalid syntax"
    );
    let (status, _headers, body) = http_get(monitor, "/jsz?limit=maybe").await;
    assert_eq!(status, 400);
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "Error decoding int for 'limit': strconv.Atoi: parsing \"maybe\": invalid syntax"
    );

    // Any $JS.API.* handling ends the pristine baseline. S42 now projects the
    // dynamic API counters; even an unknown STREAM.INFO has total1/errors1
    // while all stream usage remains zero.
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\n\
             PUB $JS.API.STREAM.INFO.MISSING _INBOX.jsz 2\r\n{}\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let mut after_missing = expected.clone();
    after_missing["api"] = serde_json::json!({"total": 1, "errors": 1, "level": 5});
    let mut after_missing_account = account_detail.clone();
    after_missing_account[0]["api"] = serde_json::json!({"total": 1, "errors": 1, "level": 0});
    for (path, expect_account_details) in [
        ("/jsz", false),
        ("/jsz?accounts=1", true),
        ("/jsz?acc=$G", true),
        ("/jsz?leader-only=1", false),
    ] {
        let (status, headers, body) = http_get(monitor, path).await;
        assert_eq!(status, 200, "{path}");
        let mut value = as_json(status, &headers, &body);
        value["server_id"] = serde_json::json!("<server_id>");
        value["now"] = serde_json::json!("<now>");
        let mut wanted = after_missing.clone();
        if expect_account_details {
            wanted["account_details"] = after_missing_account.clone();
        }
        assert_eq!(value, wanted, "{path}");
    }
    // consumers=1 implies streams/accounts. With no stream/consumer present it
    // is the same empty account projection; consumer_detail only becomes
    // unsupported once a consumer actually exists.
    let (status, headers, body) = http_get(monitor, "/jsz?consumers=1").await;
    assert_eq!(status, 200);
    let mut value = as_json(status, &headers, &body);
    value["server_id"] = serde_json::json!("<server_id>");
    value["now"] = serde_json::json!("<now>");
    let mut wanted = after_missing.clone();
    wanted["account_details"] = after_missing_account.clone();
    assert_eq!(value, wanted);
    // The S40 accountz JS-on dynamic projection is limited to ordinary
    // application subjects before any $JS.API.* handling; API activity can
    // change real internal import/subscription counts not modeled here.
    let (status, _headers, body) = http_get(monitor, "/accountz?acc=$G").await;
    assert_eq!(status, 501);
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "account detail is not supported"
    );
    let (status, _headers, body) = http_get(monitor, "/subsz?acc=$G").await;
    assert_eq!(status, 501);
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "subsz is not supported in this state"
    );
    drop(client);
    server.shutdown().await;

    // The S39 projection needs an explicit -sd/--store_dir so the
    // environment-dependent config.store_dir can be reflected exactly.
    let mut no_store = local_config();
    no_store.jetstream = true;
    let server = TestServer::with_config(no_store).await;
    let monitor = server.monitor_addr().expect("monitoring listener");
    let (status, _headers, body) = http_get(monitor, "/jsz").await;
    assert_eq!(status, 501);
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "jetstream /jsz requires explicit store_dir in this subset"
    );
    let (status, _headers, body) = http_get(monitor, "/jsz?accounts=maybe").await;
    assert_eq!(status, 400);
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "Error decoding boolean for 'accounts': strconv.ParseBool: parsing \"maybe\": invalid syntax"
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connz_auth_adds_authorized_user_for_users_and_no_auth_user() {
    let mut config = local_config();
    config
        .apply_config_text(
            r#"
authorization {
    users: [
        { user: "guest", password: "guestpw" },
        { user: "alice", password: "alicepw" },
        { user: "bob", password: "bobpw" }
    ]
}
no_auth_user: "guest"
"#,
        )
        .unwrap();
    let server = TestServer::with_config(config).await;
    let monitor = server.monitor_addr().expect("monitoring listener");

    let (mut guest, _) = Client::connect_and_read_info(server.addr()).await;
    guest
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true,\"name\":\"noauth-guest\"}\r\nPING\r\n",
        )
        .await;
    assert_eq!(guest.read_frame().await, Frame::Pong);
    let mut authenticated = Vec::new();
    for (user, password, name) in [
        ("alice", "alicepw", "alice-client"),
        ("bob", "bobpw", "bob-client"),
    ] {
        let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
        client
            .send_text(&format!(
                "CONNECT {{\"verbose\":false,\"pedantic\":false,\"headers\":true,\"user\":\"{user}\",\"pass\":\"{password}\",\"name\":\"{name}\"}}\r\nPING\r\n"
            ))
            .await;
        assert_eq!(client.read_frame().await, Frame::Pong);
        authenticated.push(client);
    }

    for (path, expect_auth) in [
        ("/connz?auth=1", true),
        ("/connz?auth=true", true),
        ("/connz", false),
        ("/connz?auth=0", false),
    ] {
        let (status, headers, body) = http_get(monitor, path).await;
        let value = as_json(status, &headers, &body);
        assert_eq!(value["total"], 3);
        let mut found = std::collections::HashMap::new();
        for connection in value["connections"].as_array().unwrap() {
            let name = connection["name"].as_str().unwrap().to_owned();
            if expect_auth {
                found.insert(
                    name,
                    connection["authorized_user"].as_str().unwrap().to_owned(),
                );
            } else {
                assert!(
                    connection.get("authorized_user").is_none(),
                    "{path}: {connection}"
                );
            }
        }
        if expect_auth {
            assert_eq!(found.get("noauth-guest").map(String::as_str), Some("guest"));
            assert_eq!(found.get("alice-client").map(String::as_str), Some("alice"));
            assert_eq!(found.get("bob-client").map(String::as_str), Some("bob"));
        }
    }
    let (status, headers, body) = http_get(monitor, "/connz?auth=maybe").await;
    assert_eq!(status, 400);
    assert_eq!(
        headers.get("content-type").map(String::as_str),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "Error decoding boolean for 'auth': strconv.ParseBool: parsing \"maybe\": invalid syntax"
    );
    drop(authenticated);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accountz_idle_default_account_detail_subset() {
    let server = TestServer::with_config(local_config()).await;
    let monitor = server.monitor_addr().expect("monitoring listener");
    for path in ["/accountz?acc=$G", "/accountz?acc=$G&include_unused=true"] {
        let (status, headers, body) = http_get(monitor, path).await;
        let value = as_json(status, &headers, &body);
        assert_eq!(value["system_account"], "$SYS");
        assert!(value["server_id"].as_str().is_some_and(|id| !id.is_empty()));
        assert!(value["now"].as_str().is_some_and(|now| now.ends_with('Z')));
        let detail = &value["account_detail"];
        assert_eq!(detail["account_name"], "$G");
        assert!(
            detail["update_time"]
                .as_str()
                .is_some_and(|time| time.ends_with('Z'))
        );
        assert_eq!(detail["expired"], false);
        assert_eq!(detail["complete"], true);
        assert_eq!(detail["jetstream_enabled"], false);
        assert_eq!(detail["leafnode_connections"], 0);
        assert_eq!(detail["client_connections"], 0);
        assert_eq!(detail["subscriptions"], 4);
        assert_eq!(detail["name_tag"], "$G");
        assert_eq!(
            detail["sublist_stats"],
            serde_json::json!({
                "num_subscriptions": 4, "num_cache": 0, "num_inserts": 4,
                "num_removes": 0, "num_matches": 0, "cache_hit_rate": 0,
                "max_fanout": 0, "avg_fanout": 0,
            })
        );
        let imports = detail["imports"].as_array().unwrap();
        assert_eq!(imports.len(), 4);
        let mut destinations: Vec<&str> = imports
            .iter()
            .map(|item| item["to"].as_str().unwrap())
            .collect();
        destinations.sort_unstable();
        assert_eq!(
            destinations,
            vec![
                "$SYS.REQ.ACCOUNT.PING.CONNZ",
                "$SYS.REQ.ACCOUNT.PING.STATZ",
                "$SYS.REQ.SERVER.PING.CONNZ",
                "$SYS.REQ.USER.INFO",
            ]
        );
        assert!(imports.iter().all(|item| item["account"] == "$SYS"
            && item["type"] == "service"
            && item["invalid"] == false
            && item["tracking"] == false));
    }
    let (status, headers, body) = http_get(monitor, "/accountz?acc=$SYS").await;
    let value = as_json(status, &headers, &body);
    let detail = &value["account_detail"];
    assert_eq!(detail["account_name"], "$SYS");
    assert_eq!(detail["is_system"], true);
    assert_eq!(detail["subscriptions"], 56);
    assert_eq!(detail["name_tag"], "$SYS");
    assert_eq!(detail["imports"].as_array().unwrap().len(), 1);
    assert_eq!(detail["imports"][0]["to"], "$SYS.REQ.USER.INFO");
    assert_eq!(detail["exports"].as_array().unwrap().len(), 4);
    assert_eq!(
        detail["sublist_stats"],
        serde_json::json!({
            "num_subscriptions": 56, "num_cache": 4, "num_inserts": 56,
            "num_removes": 0, "num_matches": 5, "cache_hit_rate": 0.2,
            "max_fanout": 1, "avg_fanout": 0.75,
        })
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accountz_jetstream_on_g_dynamic_and_sys_unsupported() {
    let mut config = local_config();
    config.jetstream = true;
    config.store_dir = Some(std::path::PathBuf::from("/tmp/nats-rs-accountz-js-store"));
    let server = TestServer::with_config(config).await;
    let monitor = server.monitor_addr().expect("monitoring listener");

    let g_idle = as_json_from_path(monitor, "/accountz?acc=$G").await;
    let detail = &g_idle["account_detail"];
    assert_eq!(detail["account_name"], "$G");
    assert_eq!(detail["jetstream_enabled"], true);
    assert_eq!(detail["client_connections"], 0);
    assert_eq!(detail["subscriptions"], 5);
    assert_eq!(
        detail["sublist_stats"],
        serde_json::json!({
            "num_subscriptions": 5, "num_cache": 0, "num_inserts": 5,
            "num_removes": 0, "num_matches": 0, "cache_hit_rate": 0,
            "max_fanout": 0, "avg_fanout": 0,
        })
    );
    let imports = detail["imports"].as_array().unwrap();
    assert_eq!(imports.len(), 5);
    assert!(imports.contains(&serde_json::json!({
        "subject": "$JS.API.>", "account": "$SYS",
        "to": "$JS.API.>", "local_subject": "$JS.API.>",
        "type": "service", "invalid": false, "share": true, "tracking": false,
    })));
    for destination in [
        "$SYS.REQ.ACCOUNT.PING.STATZ",
        "$SYS.REQ.USER.INFO",
        "$SYS.REQ.ACCOUNT.PING.CONNZ",
        "$SYS.REQ.SERVER.PING.CONNZ",
    ] {
        assert!(
            imports.iter().any(|item| item["to"] == destination),
            "{destination}"
        );
    }

    // Reference $SYS counters with JetStream on drift asynchronously even
    // without client traffic (observed matches/cache 5/4, 6/4, 6/5 across
    // startup timings), so no fixed 58-subscription projection is claimed.
    let (status, headers, body) = http_get(monitor, "/accountz?acc=$SYS").await;
    assert_eq!(status, 501);
    assert_eq!(
        headers.get("content-type").map(String::as_str),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "account detail is not supported"
    );

    let (mut first, _) = Client::connect_and_read_info(server.addr()).await;
    first
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\n\
             SUB foo 1\r\nSUB work q1 2\r\nPING\r\n",
        )
        .await;
    assert_eq!(first.read_frame().await, Frame::Pong);
    let after_subs = as_json_from_path(monitor, "/accountz?acc=$G").await;
    assert_eq!(after_subs["account_detail"]["client_connections"], 1);
    assert_eq!(after_subs["account_detail"]["subscriptions"], 7);
    assert_eq!(
        after_subs["account_detail"]["sublist_stats"],
        serde_json::json!({
            "num_subscriptions": 7, "num_cache": 0, "num_inserts": 7,
            "num_removes": 0, "num_matches": 0, "cache_hit_rate": 0,
            "max_fanout": 0, "avg_fanout": 0,
        })
    );

    first.send(b"PUB foo 1\r\nx\r\nPING\r\n").await;
    assert!(matches!(first.read_frame().await, Frame::Msg { .. }));
    assert_eq!(first.read_frame().await, Frame::Pong);
    let after_pub = as_json_from_path(monitor, "/accountz?acc=$G").await;
    assert_eq!(
        after_pub["account_detail"]["sublist_stats"],
        serde_json::json!({
            "num_subscriptions": 7, "num_cache": 1, "num_inserts": 7,
            "num_removes": 0, "num_matches": 1, "cache_hit_rate": 0,
            "max_fanout": 1, "avg_fanout": 1,
        })
    );
    first.send(b"PUB foo 1\r\ny\r\nPING\r\n").await;
    assert!(matches!(first.read_frame().await, Frame::Msg { .. }));
    assert_eq!(first.read_frame().await, Frame::Pong);
    let after_l1 = as_json_from_path(monitor, "/accountz?acc=$G").await;
    assert_eq!(
        after_l1["account_detail"]["sublist_stats"]["num_matches"],
        1
    );

    let (mut second, _) = Client::connect_and_read_info(server.addr()).await;
    second
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\n\
             PUB foo 1\r\nz\r\nPING\r\n",
        )
        .await;
    assert_eq!(second.read_frame().await, Frame::Pong);
    assert!(matches!(first.read_frame().await, Frame::Msg { .. }));
    let after_second = as_json_from_path(monitor, "/accountz?acc=$G").await;
    assert_eq!(after_second["account_detail"]["client_connections"], 2);
    assert_eq!(
        after_second["account_detail"]["sublist_stats"],
        serde_json::json!({
            "num_subscriptions": 7, "num_cache": 1, "num_inserts": 7,
            "num_removes": 0, "num_matches": 2, "cache_hit_rate": 0.5,
            "max_fanout": 1, "avg_fanout": 1,
        })
    );

    second.send_text("SUB bar 3\r\nPING\r\n").await;
    assert_eq!(second.read_frame().await, Frame::Pong);
    let after_insert = as_json_from_path(monitor, "/accountz?acc=$G").await;
    assert_eq!(
        after_insert["account_detail"]["sublist_stats"],
        serde_json::json!({
            "num_subscriptions": 8, "num_cache": 1, "num_inserts": 8,
            "num_removes": 0, "num_matches": 2, "cache_hit_rate": 0.5,
            "max_fanout": 1, "avg_fanout": 1,
        })
    );
    first.send(b"PUB foo 1\r\nw\r\nPING\r\n").await;
    assert!(matches!(first.read_frame().await, Frame::Msg { .. }));
    assert_eq!(first.read_frame().await, Frame::Pong);
    let after_key = as_json_from_path(monitor, "/accountz?acc=$G").await;
    assert_eq!(
        after_key["account_detail"]["sublist_stats"],
        serde_json::json!({
            "num_subscriptions": 8, "num_cache": 1, "num_inserts": 8,
            "num_removes": 0, "num_matches": 3, "cache_hit_rate": 2.0 / 3.0,
            "max_fanout": 1, "avg_fanout": 1,
        })
    );
    second.send_text("UNSUB 3\r\nPING\r\n").await;
    assert_eq!(second.read_frame().await, Frame::Pong);
    let after_unsub = as_json_from_path(monitor, "/accountz?acc=$G").await;
    assert_eq!(
        after_unsub["account_detail"]["sublist_stats"],
        serde_json::json!({
            "num_subscriptions": 7, "num_cache": 1, "num_inserts": 8,
            "num_removes": 1, "num_matches": 3, "cache_hit_rate": 2.0 / 3.0,
            "max_fanout": 1, "avg_fanout": 1,
        })
    );

    // After client activity $SYS dynamic counters remain unimplemented.
    let (status, headers, body) = http_get(monitor, "/accountz?acc=$SYS").await;
    assert_eq!(status, 501);
    assert_eq!(
        headers.get("content-type").map(String::as_str),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "account detail is not supported"
    );

    drop(first);
    let mut final_g = Value::Null;
    for _ in 0..50 {
        let value = as_json_from_path(monitor, "/accountz?acc=$G").await;
        if value["account_detail"]["client_connections"] == 1
            && value["account_detail"]["sublist_stats"]["num_removes"] == 3
        {
            final_g = value;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(final_g["account_detail"]["subscriptions"], 5);
    assert_eq!(
        final_g["account_detail"]["sublist_stats"],
        serde_json::json!({
            "num_subscriptions": 5, "num_cache": 0, "num_inserts": 8,
            "num_removes": 3, "num_matches": 3, "cache_hit_rate": 2.0 / 3.0,
            "max_fanout": 0, "avg_fanout": 0,
        })
    );
    drop(second);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subsz_jetstream_on_g_details_and_sys_aggregate_unsupported() {
    let mut config = local_config();
    config.jetstream = true;
    config.store_dir = Some(std::path::PathBuf::from("/tmp/nats-rs-subsz-js-store"));
    let server = TestServer::with_config(config).await;
    let monitor = server.monitor_addr().expect("monitoring listener");

    let g = subsz_json(monitor, "/subsz?acc=$G").await;
    assert_eq!(g["total"], 0);
    assert_eq!(g["num_subscriptions"], 5);
    assert_eq!(g["num_cache"], 0);
    assert_eq!(g["num_inserts"], 5);
    assert_eq!(g["num_removes"], 0);
    assert_eq!(g["num_matches"], 0);
    assert_eq!(g["cache_hit_rate"], 0);
    assert_eq!(g["max_fanout"], 0);
    assert_eq!(g["avg_fanout"], 0);
    assert!(g.get("subscriptions_list").is_none());

    let details = subsz_json(monitor, "/subsz?subs=1&acc=$G").await;
    assert_eq!(details["total"], 5);
    assert_eq!(
        details["subscriptions_list"],
        internal_g_sub_details_jetstream()
    );
    assert_eq!(details["subscriptions_list"][4]["subject"], "$JS.API.>");
    assert_eq!(details["subscriptions_list"][4]["sid"], "5");
    assert_eq!(details["subscriptions_list"][4]["cid"], 4);
    let after_first = subsz_json(monitor, "/subsz?subs=1&acc=$G&offset=1&limit=6").await;
    assert_eq!(after_first["total"], 5);
    assert_eq!(after_first["offset"], 1);
    assert_eq!(after_first["limit"], 6);
    let sids: Vec<&str> = after_first["subscriptions_list"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["sid"].as_str().unwrap())
        .collect();
    assert_eq!(sids, vec!["2", "3", "4", "5"]);
    let filtered_miss = subsz_json(monitor, "/subsz?subs=1&acc=$G&test=foo").await;
    assert_eq!(filtered_miss["total"], 0);
    assert!(filtered_miss.get("subscriptions_list").is_none());

    // Reference $SYS counters with JetStream on drift asynchronously even
    // without clients (observed matches/cache 5/4, 6/4, 6/5), so JS-on
    // $SYS and aggregate `/subsz` are deliberately unsupported (501).
    for path in ["/subsz", "/subsz?acc=$SYS", "/subsz?subs=1&acc=$SYS"] {
        let (status, headers, body) = http_get(monitor, path).await;
        assert_eq!(status, 501, "{path}");
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("text/plain; charset=utf-8")
        );
        assert_eq!(
            String::from_utf8(body).unwrap(),
            "subsz is not supported in this state"
        );
    }
    let unknown = subsz_json(monitor, "/subsz?subs=1&acc=BAD").await;
    assert_eq!(unknown["num_subscriptions"], 0);
    assert_eq!(unknown["total"], 0);

    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\n\
             SUB foo 1\r\nSUB work q1 2\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let after_subs = subsz_json(monitor, "/subsz?subs=1&acc=$G").await;
    assert_eq!(after_subs["total"], 7);
    assert_eq!(after_subs["num_subscriptions"], 7);
    assert_eq!(after_subs["num_inserts"], 7);
    assert_eq!(after_subs["num_matches"], 0);
    let list = after_subs["subscriptions_list"].as_array().unwrap();
    assert_eq!(list.len(), 7);
    assert_eq!(list[4]["subject"], "$JS.API.>");
    assert_eq!(
        list[5],
        sub_detail(5, "1", "foo", 0, None, None),
        "client details follow the five internal imports"
    );
    assert_eq!(list[6]["subject"], "work");
    assert_eq!(list[6]["qgroup"], "q1");
    assert_eq!(list[6]["sid"], "2");
    let stats_after_subs = subsz_json(monitor, "/subsz?acc=$G").await;
    assert_eq!(stats_after_subs["num_subscriptions"], 7);
    assert_eq!(stats_after_subs["num_inserts"], 7);
    assert_eq!(stats_after_subs["num_matches"], 0);
    assert_eq!(stats_after_subs["num_cache"], 0);
    assert_eq!(stats_after_subs["total"], 0);

    client.send(b"PUB foo 1\r\nx\r\nPING\r\n").await;
    assert!(matches!(client.read_frame().await, Frame::Msg { .. }));
    assert_eq!(client.read_frame().await, Frame::Pong);
    let after_pub = subsz_json(monitor, "/subsz?acc=$G").await;
    assert_eq!(after_pub["num_subscriptions"], 7);
    assert_eq!(after_pub["num_inserts"], 7);
    assert_eq!(after_pub["num_removes"], 0);
    assert_eq!(after_pub["num_matches"], 1);
    assert_eq!(after_pub["num_cache"], 1);
    assert_eq!(after_pub["max_fanout"], 1);
    assert_eq!(after_pub["avg_fanout"], 1);
    assert_eq!(after_pub["cache_hit_rate"], 0);
    let pub_details = subsz_json(monitor, "/subsz?subs=1&acc=$G").await;
    let pub_list = pub_details["subscriptions_list"].as_array().unwrap();
    assert_eq!(pub_list[4]["subject"], "$JS.API.>");
    assert_eq!(pub_list[4]["msgs"], 0);
    assert_eq!(pub_list[5]["sid"], "1");
    assert_eq!(pub_list[5]["msgs"], 1);
    assert_eq!(pub_list[6]["qgroup"], "q1");
    let pub_foo = subsz_json(monitor, "/subsz?subs=1&acc=$G&test=foo").await;
    assert_eq!(pub_foo["total"], 1);
    assert_eq!(pub_foo["subscriptions_list"][0]["subject"], "foo");
    assert_eq!(pub_foo["subscriptions_list"][0]["msgs"], 1);
    let pub_work = subsz_json(monitor, "/subsz?subs=1&acc=$G&test=work").await;
    assert_eq!(pub_work["total"], 1);
    assert_eq!(pub_work["subscriptions_list"][0]["qgroup"], "q1");
    assert_eq!(pub_work["subscriptions_list"][0]["msgs"], 0);

    client.send(b"PUB foo 1\r\ny\r\nPING\r\n").await;
    assert!(matches!(client.read_frame().await, Frame::Msg { .. }));
    assert_eq!(client.read_frame().await, Frame::Pong);
    let after_second = subsz_json(monitor, "/subsz?subs=1&acc=$G").await;
    assert_eq!(after_second["num_matches"], 1);
    assert_eq!(after_second["num_cache"], 1);
    assert_eq!(after_second["max_fanout"], 1);
    assert_eq!(after_second["avg_fanout"], 1);
    assert_eq!(after_second["subscriptions_list"][5]["msgs"], 2);

    client.send_text("UNSUB 1\r\nPING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    let after_unsub = subsz_json(monitor, "/subsz?acc=$G").await;
    assert_eq!(after_unsub["num_subscriptions"], 6);
    assert_eq!(after_unsub["num_inserts"], 7);
    assert_eq!(after_unsub["num_removes"], 1);
    assert_eq!(after_unsub["num_matches"], 1);
    assert_eq!(after_unsub["num_cache"], 0);
    assert_eq!(after_unsub["max_fanout"], 0);
    assert_eq!(after_unsub["avg_fanout"], 0);
    assert_eq!(after_unsub["cache_hit_rate"], 0);
    let unsub_details = subsz_json(monitor, "/subsz?subs=1&acc=$G").await;
    assert_eq!(unsub_details["total"], 6);
    assert_eq!(
        unsub_details["subscriptions_list"][4]["subject"],
        "$JS.API.>"
    );
    assert_eq!(unsub_details["subscriptions_list"][5]["subject"], "work");

    drop(client);
    let mut after_close = Value::Null;
    for _ in 0..50 {
        let value = subsz_json(monitor, "/subsz?acc=$G").await;
        if value["num_subscriptions"] == 5 && value["num_removes"] == 2 {
            after_close = value;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(after_close["num_subscriptions"], 5);
    assert_eq!(after_close["num_inserts"], 7);
    assert_eq!(after_close["num_removes"], 2);
    assert_eq!(after_close["num_matches"], 1);
    assert_eq!(after_close["num_cache"], 0);
    assert_eq!(after_close["max_fanout"], 0);
    assert_eq!(after_close["avg_fanout"], 0);
    let close_details = subsz_json(monitor, "/subsz?subs=1&acc=$G").await;
    assert_eq!(close_details["total"], 5);
    assert_eq!(
        close_details["subscriptions_list"],
        internal_g_sub_details_jetstream()
    );

    // After any ordinary client activity, real $SYS/all-account aggregates
    // become dynamic (cache/matches/fanout change); candidate returns 501.
    for path in ["/subsz", "/subsz?acc=$SYS", "/subsz?subs=1&acc=$SYS"] {
        let (status, headers, body) = http_get(monitor, path).await;
        assert_eq!(status, 501, "{path}");
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("text/plain; charset=utf-8")
        );
        assert_eq!(
            String::from_utf8(body).unwrap(),
            "subsz is not supported in this state"
        );
    }
    server.shutdown().await;
}

async fn js_api_json(client: &mut Client, subject: &str, payload: Value, sid: &mut u32) -> Value {
    let inbox = format!("_INBOX.jsz.dynamic.{}", *sid);
    let body = payload.to_string();
    *sid += 1;
    let request = format!(
        "SUB {inbox} {}\r\nPUB {subject} {inbox} {}\r\n{}\r\n",
        *sid,
        body.len(),
        body
    );
    client.send_text(&request).await;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            match client.read_frame().await {
                Frame::Msg {
                    subject, payload, ..
                } if subject == inbox => {
                    return serde_json::from_slice(&payload).unwrap();
                }
                Frame::Pong | Frame::Ok => {}
                other => panic!("unexpected frame while waiting for JS API reply: {other:?}"),
            }
        }
    })
    .await
    .expect("JS API reply timeout")
}

async fn jsz_dynamic(monitor: SocketAddr, path: &str) -> Value {
    let (status, headers, body) = http_get(monitor, path).await;
    let mut value = as_json(status, &headers, &body);
    value["server_id"] = serde_json::json!("<server_id>");
    value["now"] = serde_json::json!("<now>");
    value
}

async fn js_pull_next(client: &mut Client, sid: &str) -> (String, Vec<u8>) {
    let request = format!(
        "SUB _INBOX.pull.js {sid}\r\n\
         PUB $JS.API.CONSUMER.MSG.NEXT.ORDERS.C1 _INBOX.pull.js 11\r\n{{\"batch\":1}}\r\n"
    );
    client.send_text(&request).await;
    loop {
        match client.read_frame().await {
            Frame::Msg {
                subject,
                reply,
                payload,
                ..
            } if subject == "orders.new" => {
                return (reply.expect("JetStream ACK reply subject"), payload);
            }
            Frame::Pong | Frame::Ok => {}
            other => panic!("unexpected frame while waiting for JetStream delivery: {other:?}"),
        }
    }
}

async fn js_ack(client: &mut Client, reply: &str) {
    client
        .send_text(&format!("PUB {reply} 0\r\n\r\nPING\r\n"))
        .await;
    loop {
        match client.read_frame().await {
            Frame::Pong => break,
            Frame::Ok => {}
            Frame::Msg { .. } | Frame::Hmsg { .. } => {}
            other => panic!("unexpected frame while waiting for ACK processing: {other:?}"),
        }
    }
}

async fn js_nak(client: &mut Client, reply: &str) {
    client
        .send_text(&format!("PUB {reply} 4\r\n-NAK\r\nPING\r\n"))
        .await;
    loop {
        match client.read_frame().await {
            Frame::Pong => break,
            Frame::Ok => {}
            Frame::Msg { .. } | Frame::Hmsg { .. } => {}
            other => panic!("unexpected frame while waiting for NAK processing: {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsz_dynamic_usage_api_counters_and_stream_details() {
    let mut config = local_config();
    config.jetstream = true;
    config.store_dir = Some(std::path::PathBuf::from("/tmp/nats-rs-jsz-dynamic-store"));
    let server = TestServer::with_config(config).await;
    let monitor = server.monitor_addr().expect("monitoring listener");
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    let mut sid = 0u32;

    let missing = js_api_json(
        &mut client,
        "$JS.API.STREAM.INFO.MISSING",
        serde_json::json!({}),
        &mut sid,
    )
    .await;
    assert_eq!(missing["error"]["code"], 404);
    assert_eq!(missing["error"]["err_code"], 10059);
    assert_eq!(missing["error"]["description"], "stream not found");
    let value = jsz_dynamic(monitor, "/jsz").await;
    assert_eq!(
        value["api"],
        serde_json::json!({"total":1,"errors":1,"level":5})
    );
    assert_eq!(value["streams"], 0);
    assert_eq!(value["consumers"], 0);
    assert_eq!(value["messages"], 0);
    assert_eq!(value["bytes"], 0);
    assert_eq!(value["memory"], 0);
    assert_eq!(value["storage"], 0);
    assert_eq!(value["reserved_memory"], 0);
    assert_eq!(value["reserved_storage"], 0);
    assert_eq!(value["accounts"], 1);
    assert_eq!(value["ha_assets"], 0);
    assert_eq!(value["total"], 1);
    assert!(value.get("account_details").is_none());
    let value = jsz_dynamic(monitor, "/jsz?accounts=1").await;
    assert_eq!(value["account_details"].as_array().unwrap().len(), 1);
    assert_eq!(value["account_details"][0]["memory"], 0);
    assert_eq!(
        value["account_details"][0]["api"],
        serde_json::json!({"total":1,"errors":1,"level":0})
    );
    assert!(value["account_details"][0].get("stream_detail").is_none());

    let created = js_api_json(
        &mut client,
        "$JS.API.STREAM.CREATE.ORDERS",
        serde_json::json!({"name":"ORDERS","subjects":["orders.>"],"storage":"memory"}),
        &mut sid,
    )
    .await;
    assert_eq!(created["did_create"], true);
    assert_eq!(created["config"]["name"], "ORDERS");
    assert_eq!(created["config"]["storage"], "memory");
    let value = jsz_dynamic(monitor, "/jsz").await;
    assert_eq!(
        value["api"],
        serde_json::json!({"total":2,"errors":1,"level":5})
    );
    assert_eq!(value["streams"], 1);
    assert_eq!(value["consumers"], 0);
    assert_eq!(value["messages"], 0);
    assert_eq!(value["bytes"], 0);
    assert_eq!(value["memory"], 0);
    assert_eq!(value["storage"], 0);
    assert_eq!(value["total"], 1);
    assert!(value.get("account_details").is_none());
    let accounts = jsz_dynamic(monitor, "/jsz?accounts=1").await;
    let detail = &accounts["account_details"][0];
    assert_eq!(detail["name"], "$G");
    assert_eq!(detail["id"], "$G");
    assert_eq!(detail["memory"], 0);
    assert_eq!(detail["storage"], 0);
    assert_eq!(detail["reserved_memory"], u64::MAX);
    assert_eq!(detail["reserved_storage"], u64::MAX);
    assert_eq!(detail["accounts"], 0);
    assert_eq!(detail["ha_assets"], 0);
    assert_eq!(
        detail["api"],
        serde_json::json!({"total":2,"errors":1,"level":0})
    );
    assert!(detail.get("stream_detail").is_none());

    let streams = jsz_dynamic(monitor, "/jsz?streams=1").await;
    assert_eq!(
        streams["api"],
        serde_json::json!({"total":2,"errors":1,"level":5})
    );
    assert_eq!(streams["account_details"].as_array().unwrap().len(), 1);
    let listed = &streams["account_details"][0]["stream_detail"];
    assert_eq!(listed.as_array().unwrap().len(), 1);
    assert_eq!(listed[0]["name"], "ORDERS");
    assert!(listed[0]["created"].as_str().unwrap().ends_with('Z'));
    assert_eq!(listed[0]["cluster"]["leader"], "nats-rs-monitor-test");
    assert_eq!(
        listed[0]["state"],
        serde_json::json!({
            "messages":0,"bytes":0,"first_seq":0,"first_ts":"0001-01-01T00:00:00Z",
            "last_seq":0,"last_ts":"0001-01-01T00:00:00Z","consumer_count":0,
        })
    );
    assert!(listed[0].get("config").is_none());
    let with_config = jsz_dynamic(monitor, "/jsz?streams=1&config=1").await;
    let mut expected_config = created["config"].clone();
    expected_config["metadata"] = serde_json::json!({"_nats.req.level":"0"});
    assert_eq!(
        with_config["account_details"][0]["stream_detail"][0]["config"],
        expected_config
    );
    let raft = jsz_dynamic(monitor, "/jsz?raft=1").await;
    assert_eq!(raft["streams_leader"], 1);
    assert!(raft.get("consumers_leader").is_none());
    assert!(raft.get("account_details").is_none());
    let streams_raft = jsz_dynamic(monitor, "/jsz?streams=1&raft=1").await;
    assert_eq!(streams_raft["streams_leader"], 1);
    assert!(
        streams_raft["account_details"][0]["stream_detail"][0]
            .get("raft_group")
            .is_none()
    );
    let just_config = jsz_dynamic(monitor, "/jsz?config=1").await;
    assert!(just_config.get("account_details").is_none());
    assert_eq!(just_config["streams"], 1);

    client.send(b"PUB orders.new 5\r\nhello\r\nPING\r\n").await;
    loop {
        if matches!(client.read_frame().await, Frame::Pong) {
            break;
        }
    }
    let value = jsz_dynamic(monitor, "/jsz").await;
    assert_eq!(
        value["api"],
        serde_json::json!({"total":2,"errors":1,"level":5})
    );
    assert_eq!(value["streams"], 1);
    assert_eq!(value["messages"], 1);
    assert_eq!(value["bytes"], 31);
    assert_eq!(value["memory"], 31);
    assert_eq!(value["storage"], 0);
    let streams = jsz_dynamic(monitor, "/jsz?streams=1").await;
    let state = &streams["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(state["messages"], 1);
    assert_eq!(state["bytes"], 31);
    assert_eq!(state["first_seq"], 1);
    assert_eq!(state["last_seq"], 1);
    assert_eq!(state["num_subjects"], 1);
    assert_eq!(state["consumer_count"], 0);
    assert_ne!(state["first_ts"], "0001-01-01T00:00:00Z");
    assert_ne!(state["last_ts"], "0001-01-01T00:00:00Z");

    client
        .send(b"PUB orders.new 7\r\nworld!!\r\nPING\r\n")
        .await;
    loop {
        if matches!(client.read_frame().await, Frame::Pong) {
            break;
        }
    }
    let value = jsz_dynamic(monitor, "/jsz").await;
    assert_eq!(value["messages"], 2);
    assert_eq!(value["bytes"], 64);
    assert_eq!(value["memory"], 64);
    assert_eq!(
        value["api"],
        serde_json::json!({"total":2,"errors":1,"level":5})
    );

    let consumer = js_api_json(
        &mut client,
        "$JS.API.CONSUMER.CREATE.ORDERS.C1",
        serde_json::json!({
            "stream_name":"ORDERS",
            "config":{"durable_name":"C1","ack_policy":"explicit","filter_subject":"orders.>"}
        }),
        &mut sid,
    )
    .await;
    assert_eq!(consumer["name"], "C1");
    let value = jsz_dynamic(monitor, "/jsz").await;
    assert_eq!(
        value["api"],
        serde_json::json!({"total":3,"errors":1,"level":5})
    );
    assert_eq!(value["streams"], 1);
    assert_eq!(value["consumers"], 1);
    assert_eq!(value["messages"], 2);
    assert_eq!(value["bytes"], 64);
    let streams = jsz_dynamic(monitor, "/jsz?streams=1").await;
    let state = &streams["account_details"][0]["stream_detail"][0]["state"];
    assert_eq!(state["consumer_count"], 1);
    assert_eq!(state["messages"], 2);
    let raft = jsz_dynamic(monitor, "/jsz?raft=1").await;
    assert_eq!(raft["consumers_leader"], 1);
    assert_eq!(raft["streams_leader"], 1);
    let _info = js_api_json(
        &mut client,
        "$JS.API.STREAM.INFO.ORDERS",
        serde_json::json!({}),
        &mut sid,
    )
    .await;
    let _cinfo = js_api_json(
        &mut client,
        "$JS.API.CONSUMER.INFO.ORDERS.C1",
        serde_json::json!({}),
        &mut sid,
    )
    .await;
    let value = jsz_dynamic(monitor, "/jsz").await;
    assert_eq!(
        value["api"],
        serde_json::json!({"total":5,"errors":1,"level":5})
    );
    assert_eq!(value["streams"], 1);
    assert_eq!(value["consumers"], 1);
    assert_eq!(value["messages"], 2);
    assert_eq!(value["bytes"], 64);
    let accounts = jsz_dynamic(monitor, "/jsz?accounts=1").await;
    assert_eq!(accounts["account_details"][0]["memory"], 64);
    assert_eq!(
        accounts["account_details"][0]["api"],
        serde_json::json!({"total":5,"errors":1,"level":0})
    );

    // S43 adds consumer_detail when consumers=1 and a consumer exists.
    let dynamic_consumers = jsz_dynamic(monitor, "/jsz?consumers=1").await;
    let detail = &dynamic_consumers["account_details"][0]["stream_detail"][0]["consumer_detail"];
    assert_eq!(detail.as_array().unwrap().len(), 1);
    assert_eq!(detail[0]["stream_name"], "ORDERS");
    assert_eq!(detail[0]["name"], "C1");
    assert_eq!(
        detail[0]["delivered"],
        serde_json::json!({"consumer_seq":0,"stream_seq":0})
    );
    assert_eq!(
        detail[0]["ack_floor"],
        serde_json::json!({"consumer_seq":0,"stream_seq":0})
    );
    assert_eq!(detail[0]["num_ack_pending"], 0);
    assert_eq!(detail[0]["num_redelivered"], 0);
    assert_eq!(detail[0]["num_waiting"], 0);
    assert_eq!(detail[0]["num_pending"], 2);
    assert!(detail[0].get("config").is_none());
    assert!(detail[0].get("type").is_none());
    assert!(
        detail[0]["created"]
            .as_str()
            .is_some_and(|value| value.ends_with('Z'))
    );
    assert!(
        detail[0]["ts"]
            .as_str()
            .is_some_and(|value| value.ends_with('Z'))
    );
    let with_consumer_config = jsz_dynamic(monitor, "/jsz?consumers=1&config=1").await;
    let mut expected_consumer_config = consumer["config"].clone();
    expected_consumer_config["metadata"] = serde_json::json!({"_nats.req.level":"0"});
    assert_eq!(
        with_consumer_config["account_details"][0]["stream_detail"][0]["consumer_detail"][0]["config"],
        expected_consumer_config
    );
    assert_eq!(
        with_consumer_config["account_details"][0]["stream_detail"][0]["config"]["metadata"],
        serde_json::json!({"_nats.req.level":"0"})
    );

    // S43: delivered/ack_floor last_active and pending counters follow pull
    // delivery and explicit ACK through the shared consumer state.
    let (first_reply, first_payload) = js_pull_next(&mut client, "100").await;
    assert_eq!(first_payload, b"hello");
    assert!(first_reply.starts_with("$JS.ACK.ORDERS.C1."));
    let value = jsz_dynamic(monitor, "/jsz?consumers=1").await;
    let consumer_detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(consumer_detail["delivered"]["consumer_seq"], 1);
    assert_eq!(consumer_detail["delivered"]["stream_seq"], 1);
    assert!(
        consumer_detail["delivered"]["last_active"]
            .as_str()
            .unwrap()
            .ends_with('Z')
    );
    assert_eq!(
        consumer_detail["ack_floor"],
        serde_json::json!({"consumer_seq":0,"stream_seq":0})
    );
    assert_eq!(consumer_detail["num_ack_pending"], 1);
    assert_eq!(consumer_detail["num_pending"], 1);
    js_ack(&mut client, &first_reply).await;
    let value = jsz_dynamic(monitor, "/jsz?consumers=1").await;
    let consumer_detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(consumer_detail["ack_floor"]["consumer_seq"], 1);
    assert_eq!(consumer_detail["ack_floor"]["stream_seq"], 1);
    assert!(
        consumer_detail["ack_floor"]["last_active"]
            .as_str()
            .unwrap()
            .ends_with('Z')
    );
    assert_eq!(consumer_detail["num_ack_pending"], 0);
    assert_eq!(consumer_detail["num_pending"], 1);
    let (second_reply, second_payload) = js_pull_next(&mut client, "101").await;
    assert_eq!(second_payload, b"world!!");
    assert!(second_reply.starts_with("$JS.ACK.ORDERS.C1."));
    let value = jsz_dynamic(monitor, "/jsz?consumers=1").await;
    let consumer_detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(consumer_detail["delivered"]["consumer_seq"], 2);
    assert_eq!(consumer_detail["delivered"]["stream_seq"], 2);
    assert_eq!(consumer_detail["ack_floor"]["consumer_seq"], 1);
    assert_eq!(consumer_detail["num_ack_pending"], 1);
    assert_eq!(consumer_detail["num_pending"], 0);
    js_ack(&mut client, &second_reply).await;
    let value = jsz_dynamic(monitor, "/jsz?consumers=1").await;
    let consumer_detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(consumer_detail["delivered"]["consumer_seq"], 2);
    assert_eq!(consumer_detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(consumer_detail["ack_floor"]["stream_seq"], 2);
    assert!(
        consumer_detail["ack_floor"]["last_active"]
            .as_str()
            .unwrap()
            .ends_with('Z')
    );
    assert_eq!(consumer_detail["num_ack_pending"], 0);
    assert_eq!(consumer_detail["num_pending"], 0);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsz_consumer_detail_tracks_nak_redelivery() {
    let mut config = local_config();
    config.jetstream = true;
    config.store_dir = Some(std::path::PathBuf::from(
        "/tmp/nats-rs-jsz-redelivery-store",
    ));
    let server = TestServer::with_config(config).await;
    let monitor = server.monitor_addr().expect("monitoring listener");
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    let mut sid = 0u32;
    let created = js_api_json(
        &mut client,
        "$JS.API.STREAM.CREATE.ORDERS",
        serde_json::json!({"name":"ORDERS","subjects":["orders.>"],"storage":"memory"}),
        &mut sid,
    )
    .await;
    assert_eq!(created["did_create"], true);
    client.send(b"PUB orders.new 5\r\nhello\r\nPING\r\n").await;
    loop {
        match client.read_frame().await {
            Frame::Pong => break,
            Frame::Ok => {}
            other => panic!("unexpected frame while waiting for stream publish: {other:?}"),
        }
    }
    client
        .send(b"PUB orders.new 7\r\nworld!!\r\nPING\r\n")
        .await;
    loop {
        match client.read_frame().await {
            Frame::Pong => break,
            Frame::Ok => {}
            other => panic!("unexpected frame while waiting for stream publish: {other:?}"),
        }
    }
    let consumer = js_api_json(
        &mut client,
        "$JS.API.CONSUMER.CREATE.ORDERS.C1",
        serde_json::json!({
            "stream_name":"ORDERS",
            "config":{"durable_name":"C1","ack_policy":"explicit","filter_subject":"orders.>"}
        }),
        &mut sid,
    )
    .await;
    assert_eq!(consumer["name"], "C1");

    let value = jsz_dynamic(monitor, "/jsz?consumers=1").await;
    let detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(
        detail["delivered"],
        serde_json::json!({"consumer_seq":0,"stream_seq":0})
    );
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 2);

    let (reply, payload) = js_pull_next(&mut client, "200").await;
    assert_eq!(payload, b"hello");
    assert!(reply.starts_with("$JS.ACK.ORDERS.C1."));
    let value = jsz_dynamic(monitor, "/jsz?consumers=1").await;
    let detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["delivered"]["consumer_seq"], 1);
    assert_eq!(detail["delivered"]["stream_seq"], 1);
    assert!(
        detail["delivered"]["last_active"]
            .as_str()
            .unwrap()
            .ends_with('Z')
    );
    assert_eq!(
        detail["ack_floor"],
        serde_json::json!({"consumer_seq":0,"stream_seq":0})
    );
    assert_eq!(detail["num_ack_pending"], 1);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 1);

    js_nak(&mut client, &reply).await;
    let value = jsz_dynamic(monitor, "/jsz?consumers=1").await;
    let detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["delivered"]["consumer_seq"], 1);
    assert_eq!(detail["num_ack_pending"], 1);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 1);

    let (redelivery_reply, redelivery_payload) = js_pull_next(&mut client, "201").await;
    assert_eq!(redelivery_payload, b"hello");
    assert!(redelivery_reply.starts_with("$JS.ACK.ORDERS.C1.2.1.2."));
    let value = jsz_dynamic(monitor, "/jsz?consumers=1").await;
    assert_eq!(
        value["api"],
        serde_json::json!({"total":2,"errors":0,"level":5})
    );
    let detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 1);
    assert!(
        detail["delivered"]["last_active"]
            .as_str()
            .unwrap()
            .ends_with('Z')
    );
    assert_eq!(
        detail["ack_floor"],
        serde_json::json!({"consumer_seq":0,"stream_seq":0})
    );
    assert_eq!(detail["num_ack_pending"], 1);
    assert_eq!(detail["num_redelivered"], 1);
    assert_eq!(detail["num_pending"], 1);
    let with_config = jsz_dynamic(monitor, "/jsz?consumers=1&config=1").await;
    let mut expected_consumer_config = consumer["config"].clone();
    expected_consumer_config["metadata"] = serde_json::json!({"_nats.req.level":"0"});
    assert_eq!(
        with_config["account_details"][0]["stream_detail"][0]["consumer_detail"][0]["config"],
        expected_consumer_config
    );

    js_ack(&mut client, &redelivery_reply).await;
    let value = jsz_dynamic(monitor, "/jsz?consumers=1").await;
    let detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["delivered"]["consumer_seq"], 2);
    assert_eq!(detail["delivered"]["stream_seq"], 1);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["ack_floor"]["stream_seq"], 1);
    assert!(
        detail["ack_floor"]["last_active"]
            .as_str()
            .unwrap()
            .ends_with('Z')
    );
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 1);

    let (second_reply, second_payload) = js_pull_next(&mut client, "202").await;
    assert_eq!(second_payload, b"world!!");
    assert!(second_reply.starts_with("$JS.ACK.ORDERS.C1.1.2.3."));
    let value = jsz_dynamic(monitor, "/jsz?consumers=1").await;
    let detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["delivered"]["consumer_seq"], 3);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert!(
        detail["delivered"]["last_active"]
            .as_str()
            .unwrap()
            .ends_with('Z')
    );
    assert_eq!(detail["ack_floor"]["consumer_seq"], 2);
    assert_eq!(detail["ack_floor"]["stream_seq"], 1);
    assert!(
        detail["ack_floor"]["last_active"]
            .as_str()
            .unwrap()
            .ends_with('Z')
    );
    assert_eq!(detail["num_ack_pending"], 1);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);

    js_ack(&mut client, &second_reply).await;
    let value = jsz_dynamic(monitor, "/jsz?streams=1&consumers=1&config=1").await;
    assert_eq!(
        value["api"],
        serde_json::json!({"total":2,"errors":0,"level":5})
    );
    let detail = &value["account_details"][0]["stream_detail"][0]["consumer_detail"][0];
    assert_eq!(detail["delivered"]["consumer_seq"], 3);
    assert_eq!(detail["delivered"]["stream_seq"], 2);
    assert_eq!(detail["ack_floor"]["consumer_seq"], 3);
    assert_eq!(detail["ack_floor"]["stream_seq"], 2);
    assert!(
        detail["ack_floor"]["last_active"]
            .as_str()
            .unwrap()
            .ends_with('Z')
    );
    assert_eq!(detail["num_ack_pending"], 0);
    assert_eq!(detail["num_redelivered"], 0);
    assert_eq!(detail["num_pending"], 0);
    assert_eq!(
        detail["config"]["metadata"],
        serde_json::json!({"_nats.req.level":"0"})
    );
    server.shutdown().await;
}
