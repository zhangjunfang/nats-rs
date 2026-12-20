mod common;

use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use common::{Client, Frame, TestServer, connect_quiet};
use nats_rs::ServerConfig;

fn local_config() -> ServerConfig {
    ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        server_name: Some("nats-rs-governance-test".into()),
        ..ServerConfig::default()
    }
}

fn userpass_config() -> ServerConfig {
    ServerConfig {
        username: Some("alice".into()),
        password: Some("s3cret".into()),
        ..local_config()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn userpass_auth_gate_and_failures() {
    let server = TestServer::with_config(userpass_config()).await;
    let (mut good, info) = Client::connect_and_read_info(server.addr()).await;
    assert_eq!(info["auth_required"], true);
    good.send_text(
        "CONNECT {\"verbose\":true,\"pedantic\":false,\"headers\":true,\"protocol\":0,\"user\":\"alice\",\"pass\":\"s3cret\"}\r\nSUB secure 1\r\nPING\r\n",
    )
    .await;
    assert_eq!(good.read_frame().await, Frame::Ok);
    assert_eq!(good.read_frame().await, Frame::Ok);
    assert_eq!(good.read_frame().await, Frame::Pong);
    good.send(b"PUB secure 2\r\nok\r\n").await;
    assert_eq!(good.read_frame().await, Frame::Ok);
    assert_eq!(
        good.read_frame().await,
        Frame::Msg {
            subject: "secure".into(),
            sid: "1".into(),
            reply: None,
            payload: b"ok".to_vec(),
        }
    );

    let (mut bad_password, _) = Client::connect_and_read_info(server.addr()).await;
    bad_password
        .send_text("CONNECT {\"verbose\":true,\"user\":\"alice\",\"pass\":\"wrong\"}\r\n")
        .await;
    assert_eq!(
        bad_password.read_frame().await,
        Frame::Error("Authorization Violation".into())
    );
    bad_password.expect_eof().await;

    let (mut bad_user, _) = Client::connect_and_read_info(server.addr()).await;
    bad_user
        .send_text("CONNECT {\"verbose\":true,\"user\":\"mallory\",\"pass\":\"s3cret\"}\r\n")
        .await;
    assert_eq!(
        bad_user.read_frame().await,
        Frame::Error("Authorization Violation".into())
    );
    bad_user.expect_eof().await;

    let (mut missing, _) = Client::connect_and_read_info(server.addr()).await;
    missing.send_text("CONNECT {}\r\n").await;
    assert_eq!(
        missing.read_frame().await,
        Frame::Error("Authorization Violation".into())
    );
    missing.expect_eof().await;

    let (mut ping_first, _) = Client::connect_and_read_info(server.addr()).await;
    ping_first.send_text("PING\r\n").await;
    assert_eq!(
        ping_first.read_frame().await,
        Frame::Error("Authorization Violation".into())
    );
    ping_first.expect_eof().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_timeout_closes_with_exact_error() {
    let server = TestServer::with_config(ServerConfig {
        auth_timeout: Duration::from_millis(80),
        ..userpass_config()
    })
    .await;
    let (mut silent, _) = Client::connect_and_read_info(server.addr()).await;
    // No CONNECT is sent. The timer starts at connection setup.
    assert_eq!(
        silent.read_frame().await,
        Frame::Error("Authentication Timeout".into())
    );
    silent.expect_eof().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn token_precedence_and_password_only_not_auth() {
    let server = TestServer::with_config(ServerConfig {
        auth_token: Some("topsecret".into()),
        ..userpass_config()
    })
    .await;
    let (mut token, info) = Client::connect_and_read_info(server.addr()).await;
    assert_eq!(info["auth_required"], true);
    token
        .send_text(
            "CONNECT {\"verbose\":true,\"pedantic\":false,\"headers\":true,\"protocol\":0,\"auth_token\":\"topsecret\"}\r\nPING\r\n",
        )
        .await;
    assert_eq!(token.read_frame().await, Frame::Ok);
    assert_eq!(token.read_frame().await, Frame::Pong);

    let (mut password, _) = Client::connect_and_read_info(server.addr()).await;
    password
        .send_text("CONNECT {\"verbose\":true,\"user\":\"alice\",\"pass\":\"s3cret\"}\r\n")
        .await;
    assert_eq!(
        password.read_frame().await,
        Frame::Error("Authorization Violation".into())
    );
    password.expect_eof().await;
    server.shutdown().await;

    let password_only = TestServer::with_config(ServerConfig {
        password: Some("onlypass".into()),
        ..local_config()
    })
    .await;
    let (mut client, info) = Client::connect_and_read_info(password_only.addr()).await;
    assert!(info.get("auth_required").is_none());
    client.send_text("CONNECT {}\r\nPING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Pong);
    password_only.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_connect_requires_auth_again_and_retains_old_credentials() {
    let server = TestServer::with_config(userpass_config()).await;
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":true,\"pedantic\":false,\"headers\":true,\"protocol\":0,\"user\":\"alice\",\"pass\":\"s3cret\"}\r\nSUB gone 1\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Pong);

    // Missing user/pass in the second CONNECT retain the accepted values.
    client
        .send_text("CONNECT {\"verbose\":false}\r\nPING\r\n")
        .await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    // ...but the second CONNECT still clears subscriptions.
    client.send(b"PUB gone 1\r\nx\r\nPING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    client
        .send_text("CONNECT {\"verbose\":false,\"user\":\"alice\",\"pass\":\"wrong\"}\r\n")
        .await;
    assert_eq!(
        client.read_frame().await,
        Frame::Error("Authorization Violation".into())
    );
    client.expect_eof().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_pongs_trigger_stale_connection_after_max_outstanding() {
    let server = TestServer::with_config(ServerConfig {
        ping_interval: Duration::from_millis(60),
        max_pings_out: 2,
        ..local_config()
    })
    .await;
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut client, "").await;
    assert_eq!(client.read_frame().await, Frame::Ping);
    assert_eq!(client.read_frame().await, Frame::Ping);
    assert_eq!(
        client.read_frame().await,
        Frame::Error("Stale Connection".into())
    );
    client.expect_eof().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pongs_clear_outstanding_pings_and_keep_connection_usable() {
    let server = TestServer::with_config(ServerConfig {
        ping_interval: Duration::from_millis(50),
        max_pings_out: 1,
        ..local_config()
    })
    .await;
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    connect_quiet(&mut client, "").await;

    for _ in 0..3 {
        assert_eq!(client.read_frame().await, Frame::Ping);
        client.send_text("PONG\r\n").await;
    }
    client.send_text("PING\r\n").await;
    let mut client_pong = false;
    while !client_pong {
        match client.read_frame().await {
            Frame::Pong => client_pong = true,
            Frame::Ping => client.send_text("PONG\r\n").await,
            other => panic!("unexpected liveness frame: {other:?}"),
        }
    }
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn max_connections_rejects_after_info_and_slot_is_released_on_close() {
    let server = TestServer::with_config(ServerConfig {
        max_connections: 2,
        ..local_config()
    })
    .await;
    let (mut first, _) = Client::connect_and_read_info(server.addr()).await;
    first
        .send_text("CONNECT {\"verbose\":false,\"headers\":true}\r\nPING\r\n")
        .await;
    assert_eq!(first.read_frame().await, Frame::Pong);
    let (mut second, _) = Client::connect_and_read_info(server.addr()).await;
    second
        .send_text("CONNECT {\"verbose\":false,\"headers\":true}\r\nPING\r\n")
        .await;
    assert_eq!(second.read_frame().await, Frame::Pong);

    let (mut rejected, _) = Client::connect_and_read_info(server.addr()).await;
    assert_eq!(
        rejected.read_frame().await,
        Frame::Error("maximum connections exceeded".into())
    );
    rejected.expect_eof().await;

    drop(first);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let (mut replacement, _) = Client::connect_and_read_info(server.addr()).await;
    replacement
        .send_text("CONNECT {\"verbose\":false,\"headers\":true}\r\nPING\r\n")
        .await;
    assert_eq!(replacement.read_frame().await, Frame::Pong);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn max_subscriptions_precedes_duplicate_sid_and_unsub_frees_slots() {
    let server = TestServer::with_config(ServerConfig {
        max_subscriptions: Some(2),
        ..local_config()
    })
    .await;
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(
            "CONNECT {\"verbose\":true,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\nPING\r\n",
        )
        .await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Pong);

    client.send_text("SUB one a\r\nSUB two b\r\nPING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Pong);

    client.send_text("SUB three c\r\nPING\r\n").await;
    assert_eq!(
        client.read_frame().await,
        Frame::Error("maximum subscriptions exceeded".into())
    );
    assert_eq!(client.read_frame().await, Frame::Pong);

    // At the limit, upstream checks MaxSubs before noticing that `a` exists.
    client.send_text("SUB ignored a\r\nPING\r\n").await;
    assert_eq!(
        client.read_frame().await,
        Frame::Error("maximum subscriptions exceeded".into())
    );
    assert_eq!(client.read_frame().await, Frame::Pong);

    client.send_text("UNSUB a\r\nPING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Pong);
    client.send_text("SUB three c\r\nPING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Pong);

    client.send_text("UNSUB b 1\r\nPING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Pong);
    client.send(b"PUB two 1\r\nx\r\nPING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(
        client.read_frame().await,
        Frame::Msg {
            subject: "two".into(),
            sid: "b".into(),
            reply: None,
            payload: b"x".to_vec(),
        }
    );
    assert_eq!(client.read_frame().await, Frame::Pong);

    // Auto-unsubscribe removed `b`, so a new sid fits again.
    client.send_text("SUB four d\r\nPING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(client.read_frame().await, Frame::Pong);
    client.send_text("SUB five e\r\nPING\r\n").await;
    assert_eq!(
        client.read_frame().await,
        Frame::Error("maximum subscriptions exceeded".into())
    );
    assert_eq!(client.read_frame().await, Frame::Pong);
    server.shutdown().await;
}
