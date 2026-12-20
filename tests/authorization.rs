mod common;

use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use common::{Client, Frame, TestServer};
use nats_rs::ServerConfig;

const MULTI_USER: &str = r#"
authorization {
    timeout: 0.2
    users: [
        { user: "alice", password: "alicepw", permissions: {
            publish: { allow: ["pub.*", "req.>"], deny: ["pub.secret"] }
            subscribe: { allow: ["sub.*", "pub.*", "inbox.>"], deny: ["sub.secret"] }
        } }
        { user: "bob", password: "bobpw", permissions: { publish: ">", subscribe: ">" } }
        { user: "carol", password: "carolpw", permissions: { publish: ["only.pub"] } }
    ]
}
"#;

fn local_config(text: &str) -> ServerConfig {
    let mut config = ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        server_name: Some("nats-rs-authz-test".into()),
        ..ServerConfig::default()
    };
    config.apply_config_text(text).expect("config parses");
    config
}

fn connect_args(user: &str, password: &str, verbose: bool) -> String {
    format!(
        "CONNECT {{\"verbose\":{verbose},\"pedantic\":false,\"headers\":true,\"protocol\":0,\"echo\":true,\"user\":\"{user}\",\"pass\":\"{password}\"}}\r\n"
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multiuser_auth_subscription_permissions_and_queue_error_text() {
    let server = TestServer::with_config(local_config(MULTI_USER)).await;
    let (mut alice, info) = Client::connect_and_read_info(server.addr()).await;
    assert_eq!(info["auth_required"], true);
    alice
        .send_text(&connect_args("alice", "alicepw", true))
        .await;
    assert_eq!(alice.barrier().await, vec![Frame::Ok, Frame::Pong]);

    alice
        .send_text(concat!(
            "SUB sub.ok s1\r\nSUB sub.secret s2\r\nSUB sub.> s3\r\n",
            "SUB other workers s4\r\nSUB sub.* s5\r\nSUB inbox.> s6\r\n"
        ))
        .await;
    assert_eq!(
        alice.barrier().await,
        vec![
            Frame::Ok,
            Frame::Error("Permissions Violation for Subscription to \"sub.secret\"".into()),
            Frame::Error("Permissions Violation for Subscription to \"sub.>\"".into()),
            Frame::Error(
                "Permissions Violation for Subscription to \"other\" using queue \"workers\""
                    .into()
            ),
            Frame::Ok,
            Frame::Ok,
            Frame::Pong,
        ]
    );

    let (mut wrong, _) = Client::connect_and_read_info(server.addr()).await;
    wrong.send_text(&connect_args("alice", "wrong", true)).await;
    assert_eq!(
        wrong.read_frame().await,
        Frame::Error("Authorization Violation".into())
    );
    wrong.expect_eof().await;

    let (mut unknown, _) = Client::connect_and_read_info(server.addr()).await;
    unknown
        .send_text(&connect_args("nobody", "alicepw", true))
        .await;
    assert_eq!(
        unknown.read_frame().await,
        Frame::Error("Authorization Violation".into())
    );
    unknown.expect_eof().await;
    server.shutdown().await;
}

const NO_AUTH_USER: &str = r#"
authorization {
    users: [
        { user: "guest", password: "guestpw", permissions: {
            publish: { allow: ["guest.>"] }
            subscribe: { allow: ["guest.>"] }
        } }
        { user: "alice", password: "secret", permissions: {
            publish: ["alice.>"], subscribe: ["alice.>"]
        } }
    ]
}
no_auth_user: "guest"
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_auth_user_fallback_permissions_info_and_config_validation() {
    let mut no_users = ServerConfig::default();
    assert_eq!(
        no_users
            .apply_config_text("no_auth_user: \"guest\"")
            .unwrap_err(),
        "no_auth_user: \"guest\" present, but users/nkeys are not defined"
    );
    let mut missing = ServerConfig::default();
    assert_eq!(
        missing
            .apply_config_text(
                "no_auth_user: \"missing\"\nauthorization { users: [{ user: \"guest\", password: \"pw\" }] }"
            )
            .unwrap_err(),
        "no_auth_user: \"missing\" not present as user or nkey in authorization block or account configuration"
    );

    let server = TestServer::with_config(local_config(NO_AUTH_USER)).await;
    let (mut guest, info) = Client::connect_and_read_info(server.addr()).await;
    assert!(
        info.get("auth_required").is_none(),
        "INFO must hide auth_required"
    );
    guest
        .send_text(
            "CONNECT {\"verbose\":true,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n",
        )
        .await;
    assert_eq!(guest.barrier().await, vec![Frame::Ok, Frame::Pong]);
    guest.send_text("SUB guest.sub.> g1\r\n").await;
    assert_eq!(guest.barrier().await, vec![Frame::Ok, Frame::Pong]);
    guest.send(b"PUB guest.ok 2\r\nhi\r\n").await;
    assert_eq!(guest.barrier().await, vec![Frame::Ok, Frame::Pong]);
    guest.send(b"PUB alice.x 2\r\nno\r\n").await;
    assert_eq!(
        guest.barrier().await,
        vec![
            Frame::Error("Permissions Violation for Publish to \"alice.x\"".into()),
            Frame::Pong,
        ]
    );
    guest.send_text("SUB alice.> a1\r\n").await;
    assert_eq!(
        guest.barrier().await,
        vec![
            Frame::Error("Permissions Violation for Subscription to \"alice.>\"".into()),
            Frame::Pong,
        ]
    );

    let (mut explicit, _) = Client::connect_and_read_info(server.addr()).await;
    explicit
        .send_text(&connect_args("guest", "guestpw", true))
        .await;
    assert_eq!(explicit.barrier().await, vec![Frame::Ok, Frame::Pong]);

    let (mut wrong, _) = Client::connect_and_read_info(server.addr()).await;
    wrong.send_text(&connect_args("guest", "wrong", true)).await;
    assert_eq!(
        wrong.read_frame().await,
        Frame::Error("Authorization Violation".into())
    );
    wrong.expect_eof().await;

    let (mut unknown, _) = Client::connect_and_read_info(server.addr()).await;
    unknown.send_text(&connect_args("nobody", "x", true)).await;
    assert_eq!(
        unknown.read_frame().await,
        Frame::Error("Authorization Violation".into())
    );
    unknown.expect_eof().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn allowed_wildcard_subscription_still_filters_denied_deliveries() {
    let server = TestServer::with_config(local_config(MULTI_USER)).await;
    let (mut alice, _) = Client::connect_and_read_info(server.addr()).await;
    alice
        .send_text(&connect_args("alice", "alicepw", false))
        .await;
    alice.send_text("SUB sub.* d1\r\n").await;
    assert_eq!(alice.barrier().await, vec![Frame::Pong]);

    let (mut bob, _) = Client::connect_and_read_info(server.addr()).await;
    bob.send_text(&connect_args("bob", "bobpw", false)).await;
    bob.send(b"PUB sub.ok 2\r\nhi\r\n").await;
    assert_eq!(bob.barrier().await, vec![Frame::Pong]);
    assert_eq!(
        alice.read_frame().await,
        Frame::Msg {
            subject: "sub.ok".into(),
            sid: "d1".into(),
            reply: None,
            payload: b"hi".to_vec(),
        }
    );
    assert_eq!(alice.barrier().await, vec![Frame::Pong]);

    bob.send(b"PUB sub.secret 3\r\nbad\r\n").await;
    assert_eq!(bob.barrier().await, vec![Frame::Pong]);
    assert!(alice.expect_silence(Duration::from_millis(100)).await);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_permissions_for_pub_and_hpub_keep_connection_usable() {
    let server = TestServer::with_config(local_config(MULTI_USER)).await;
    let (mut alice, _) = Client::connect_and_read_info(server.addr()).await;
    alice
        .send_text(&connect_args("alice", "alicepw", true))
        .await;
    assert_eq!(alice.barrier().await, vec![Frame::Ok, Frame::Pong]);
    alice.send_text("SUB pub.* p1\r\n").await;
    assert_eq!(alice.barrier().await, vec![Frame::Ok, Frame::Pong]);

    alice.send(b"PUB pub.secret 3\r\nbad\r\n").await;
    assert_eq!(
        alice.barrier().await,
        vec![
            Frame::Error("Permissions Violation for Publish to \"pub.secret\"".into()),
            Frame::Pong,
        ]
    );
    assert!(alice.expect_silence(Duration::from_millis(80)).await);

    alice.send(b"PUB pub.ok 2\r\nok\r\n").await;
    assert_eq!(
        alice.barrier().await,
        vec![
            Frame::Ok,
            Frame::Msg {
                subject: "pub.ok".into(),
                sid: "p1".into(),
                reply: None,
                payload: b"ok".to_vec(),
            },
            Frame::Pong,
        ]
    );

    let header = b"NATS/1.0\r\n\r\n";
    let denied = format!("HPUB pub.secret {} {}\r\n", header.len(), header.len() + 3);
    let mut denied = denied.into_bytes();
    denied.extend_from_slice(header);
    denied.extend_from_slice(b"abc\r\n");
    alice.send(&denied).await;
    assert_eq!(
        alice.barrier().await,
        vec![
            Frame::Error("Permissions Violation for Publish to \"pub.secret\"".into()),
            Frame::Pong,
        ]
    );
    assert!(alice.expect_silence(Duration::from_millis(80)).await);

    let mut allowed = format!("HPUB pub.ok {} {}\r\n", header.len(), header.len() + 3).into_bytes();
    allowed.extend_from_slice(header);
    allowed.extend_from_slice(b"abc\r\n");
    alice.send(&allowed).await;
    assert_eq!(
        alice.barrier().await,
        vec![
            Frame::Ok,
            Frame::Hmsg {
                subject: "pub.ok".into(),
                sid: "p1".into(),
                reply: None,
                headers: header.to_vec(),
                payload: b"abc".to_vec(),
            },
            Frame::Pong,
        ]
    );

    alice.send(b"PUB req.anything 0\r\n\r\n").await;
    assert_eq!(alice.barrier().await, vec![Frame::Ok, Frame::Pong]);
    alice.send(b"PUB other 1\r\nx\r\n").await;
    assert_eq!(
        alice.barrier().await,
        vec![
            Frame::Error("Permissions Violation for Publish to \"other\"".into()),
            Frame::Pong,
        ]
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_connect_switches_permission_set_and_still_reauthenticates() {
    let server = TestServer::with_config(local_config(MULTI_USER)).await;
    let (mut client, _) = Client::connect_and_read_info(server.addr()).await;
    client
        .send_text(&connect_args("alice", "alicepw", true))
        .await;
    assert_eq!(client.barrier().await, vec![Frame::Ok, Frame::Pong]);
    client.send_text("SUB other s1\r\n").await;
    assert_eq!(
        client.barrier().await,
        vec![
            Frame::Error("Permissions Violation for Subscription to \"other\"".into()),
            Frame::Pong,
        ]
    );

    client
        .send_text(&connect_args("carol", "carolpw", true))
        .await;
    assert_eq!(client.barrier().await, vec![Frame::Ok, Frame::Pong]);
    client.send_text("SUB other s1\r\n").await;
    assert_eq!(client.barrier().await, vec![Frame::Ok, Frame::Pong]);

    client
        .send_text(&connect_args("carol", "wrong", true))
        .await;
    assert_eq!(
        client.read_frame().await,
        Frame::Error("Authorization Violation".into())
    );
    client.expect_eof().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authorization_block_simple_auth_timeout_and_missing_section_defaults() {
    let server = TestServer::with_config(local_config(
        r#"
        authorization {
            user: "root"
            password: "pw"
            timeout: "80ms"
        }
        "#,
    ))
    .await;
    let (mut good, info) = Client::connect_and_read_info(server.addr()).await;
    assert_eq!(info["auth_required"], true);
    good.send_text(&connect_args("root", "pw", true)).await;
    assert_eq!(good.barrier().await, vec![Frame::Ok, Frame::Pong]);

    let (mut silent, _) = Client::connect_and_read_info(server.addr()).await;
    assert_eq!(
        silent.read_frame().await,
        Frame::Error("Authentication Timeout".into())
    );
    silent.expect_eof().await;
    server.shutdown().await;

    let server = TestServer::with_config(local_config(
        r#"
        authorization {
            default_permissions: { publish: ["def.>"], subscribe: ["def.>"] }
            users: [
                { user: "a", password: "1" }
                { user: "b", password: "2", permissions: { publish: "own.>" } }
            ]
        }
        "#,
    ))
    .await;
    let (mut a, _) = Client::connect_and_read_info(server.addr()).await;
    a.send_text(&connect_args("a", "1", true)).await;
    assert_eq!(a.barrier().await, vec![Frame::Ok, Frame::Pong]);
    a.send_text("SUB def.ok s1\r\n").await;
    assert_eq!(a.barrier().await, vec![Frame::Ok, Frame::Pong]);
    a.send_text("SUB own.x s2\r\n").await;
    assert_eq!(
        a.barrier().await,
        vec![
            Frame::Error("Permissions Violation for Subscription to \"own.x\"".into()),
            Frame::Pong,
        ]
    );

    let (mut b, _) = Client::connect_and_read_info(server.addr()).await;
    b.send_text(&connect_args("b", "2", true)).await;
    assert_eq!(b.barrier().await, vec![Frame::Ok, Frame::Pong]);
    // b has explicit publish permissions, but no subscribe section, so
    // subscribe is unrestricted and the default subscribe permission is not applied.
    b.send_text("SUB > b1\r\n").await;
    assert_eq!(b.barrier().await, vec![Frame::Ok, Frame::Pong]);
    b.send(b"PUB own.x 1\r\ny\r\n").await;
    assert_eq!(
        b.barrier().await,
        vec![
            Frame::Ok,
            Frame::Msg {
                subject: "own.x".into(),
                sid: "b1".into(),
                reply: None,
                payload: b"y".to_vec(),
            },
            Frame::Pong,
        ]
    );
    b.send(b"PUB def.x 1\r\ny\r\n").await;
    assert_eq!(
        b.barrier().await,
        vec![
            Frame::Error("Permissions Violation for Publish to \"def.x\"".into()),
            Frame::Pong,
        ]
    );
    server.shutdown().await;
}
