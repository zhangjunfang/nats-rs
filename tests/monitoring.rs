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
