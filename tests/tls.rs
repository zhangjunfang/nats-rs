mod common;

use std::fs::{self, File};
use std::io::BufReader as StdBufReader;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use common::{Frame, TestServer};
use nats_rs::{ServerConfig, TlsConfig};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

static NEXT_PKI: AtomicU64 = AtomicU64::new(1);

#[allow(deprecated)]
fn ring_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

struct TestPki {
    dir: PathBuf,
    ca_pem: PathBuf,
    server_pem: PathBuf,
    server_key: PathBuf,
    client_pem: PathBuf,
    client_key: PathBuf,
    rogue_pem: PathBuf,
    rogue_key: PathBuf,
}

impl TestPki {
    fn new() -> Self {
        let directory = std::env::temp_dir().join(format!(
            "nats-rs-tls-{}-{}",
            std::process::id(),
            NEXT_PKI.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&directory).unwrap();

        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "NATS Test CA");
        ca_params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();

        let server_key = KeyPair::generate().unwrap();
        let mut server_params =
            CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()]).unwrap();
        server_params
            .distinguished_name
            .push(DnType::CommonName, "localhost");
        server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let server_cert = server_params
            .signed_by(&server_key, &ca_cert, &ca_key)
            .unwrap();

        let client_key = KeyPair::generate().unwrap();
        let mut client_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        client_params
            .distinguished_name
            .push(DnType::CommonName, "nats-client");
        client_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        let client_cert = client_params
            .signed_by(&client_key, &ca_cert, &ca_key)
            .unwrap();

        let rogue_key = KeyPair::generate().unwrap();
        let mut rogue_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        rogue_params
            .distinguished_name
            .push(DnType::CommonName, "rogue-client");
        rogue_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        let rogue_cert = rogue_params.self_signed(&rogue_key).unwrap();

        let pki = Self {
            dir: directory.clone(),
            ca_pem: directory.join("ca.pem"),
            server_pem: directory.join("server.pem"),
            server_key: directory.join("server.key"),
            client_pem: directory.join("client.pem"),
            client_key: directory.join("client.key"),
            rogue_pem: directory.join("rogue.pem"),
            rogue_key: directory.join("rogue.key"),
        };
        fs::write(&pki.ca_pem, ca_cert.pem()).unwrap();
        fs::write(&pki.server_pem, server_cert.pem()).unwrap();
        fs::write(&pki.server_key, server_key.serialize_pem()).unwrap();
        fs::write(&pki.client_pem, client_cert.pem()).unwrap();
        fs::write(&pki.client_key, client_key.serialize_pem()).unwrap();
        fs::write(&pki.rogue_pem, rogue_cert.pem()).unwrap();
        fs::write(&pki.rogue_key, rogue_key.serialize_pem()).unwrap();
        pki
    }
}

impl Drop for TestPki {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn local_config() -> ServerConfig {
    ServerConfig {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port: 0,
        server_name: Some("nats-rs-tls-test".into()),
        ..ServerConfig::default()
    }
}

fn tls_config(pki: &TestPki, verify_client: bool, handshake_first: bool) -> ServerConfig {
    ServerConfig {
        tls: Some(TlsConfig {
            cert_file: pki.server_pem.clone(),
            key_file: pki.server_key.clone(),
            ca_file: verify_client.then(|| pki.ca_pem.clone()),
            verify_client,
            verify_optional: false,
            pinned_certs: Vec::new(),
            map: false,
            handshake_first,
            handshake_first_fallback: Duration::ZERO,
            min_version: None,
            cipher_suites: None,
            allow_insecure_cipher_suites: false,
            timeout: Duration::from_secs(2),
        }),
        ..local_config()
    }
}

fn read_certs(path: &Path) -> Vec<CertificateDer<'static>> {
    let mut reader = StdBufReader::new(File::open(path).unwrap());
    rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn read_key(path: &Path) -> PrivateKeyDer<'static> {
    let mut reader = StdBufReader::new(File::open(path).unwrap());
    rustls_pemfile::private_key(&mut reader).unwrap().unwrap()
}

fn client_config(ca_pem: &Path, identity: Option<(&Path, &Path)>) -> Arc<ClientConfig> {
    let mut roots = RootCertStore::empty();
    for certificate in read_certs(ca_pem) {
        roots.add(certificate).unwrap();
    }
    let builder = ClientConfig::builder_with_provider(ring_provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let config = match identity {
        Some((cert, key)) => builder
            .with_client_auth_cert(read_certs(cert), read_key(key))
            .unwrap(),
        None => builder.with_no_client_auth(),
    };
    Arc::new(config)
}

async fn connect_tls(
    stream: TcpStream,
    config: Arc<ClientConfig>,
) -> Result<TlsStream<TcpStream>, String> {
    let connector = TlsConnector::from(config);
    let server_name = ServerName::try_from("127.0.0.1")
        .map_err(|error| error.to_string())?
        .to_owned();
    connector
        .connect(server_name, stream)
        .await
        .map_err(|error| error.to_string())
}

fn parse_info_line(line: &[u8]) -> Value {
    let text = std::str::from_utf8(line).unwrap().trim_end();
    let json = text.strip_prefix("INFO ").expect("INFO line");
    serde_json::from_str(json).unwrap()
}

async fn read_plain_info(stream: &mut TcpStream) -> Value {
    let mut line = Vec::new();
    loop {
        let byte = stream.read_u8().await.unwrap();
        line.push(byte);
        if byte == b'\n' {
            break;
        }
    }
    parse_info_line(&line)
}

type TlsReadHalf = ReadHalf<TlsStream<TcpStream>>;
type TlsWriteHalf = WriteHalf<TlsStream<TcpStream>>;

struct TlsClient {
    reader: BufReader<TlsReadHalf>,
    writer: TlsWriteHalf,
}

impl TlsClient {
    async fn connect(
        addr: SocketAddr,
        config: Arc<ClientConfig>,
        handshake_first: bool,
    ) -> (Self, Value) {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let info = if handshake_first {
            None
        } else {
            Some(read_plain_info(&mut stream).await)
        };
        let tls_stream = connect_tls(stream, config)
            .await
            .expect("TLS handshake succeeds");
        let (read, write) = tokio::io::split(tls_stream);
        let mut client = Self {
            reader: BufReader::new(read),
            writer: write,
        };
        let info = match info {
            Some(info) => info,
            None => match client.read_frame().await {
                Frame::Info(info) => info,
                other => panic!("expected INFO over TLS, got {other:?}"),
            },
        };
        (client, info)
    }

    async fn send(&mut self, bytes: &[u8]) {
        self.writer.write_all(bytes).await.unwrap();
        self.writer.flush().await.unwrap();
    }

    async fn read_frame(&mut self) -> Frame {
        common::read_frame(&mut self.reader, Duration::from_secs(2))
            .await
            .expect("read frame over TLS")
    }
}

/// Attempt a TLS connection and return true when the server rejects it or
/// leaves the connection unusable before a NATS PONG can be observed.
async fn connection_rejected(addr: SocketAddr, config: Arc<ClientConfig>) -> bool {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let _info = read_plain_info(&mut stream).await;
    let Ok(mut tls_stream) = connect_tls(stream, config).await else {
        return true;
    };
    if tls_stream.write_all(b"PING\r\n").await.is_err() {
        return true;
    }
    let mut buffer = [0u8; 1];
    !matches!(
        tokio::time::timeout(Duration::from_secs(2), tls_stream.read(&mut buffer)).await,
        Ok(Ok(count)) if count > 0
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn normal_tls_sends_plaintext_info_then_encrypts_nats_session() {
    let pki = TestPki::new();
    let server = TestServer::with_config(tls_config(&pki, false, false)).await;
    let config = client_config(&pki.ca_pem, None);
    let (mut client, info) = TlsClient::connect(server.addr(), config, false).await;
    assert_eq!(info["tls_required"], true);
    assert!(info.get("tls_verify").is_none());

    client
        .send(b"CONNECT {\"verbose\":true,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n")
        .await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    client.send(b"SUB tls.foo 1\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    client.send(b"PUB tls.foo 5\r\nhello\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(
        client.read_frame().await,
        Frame::Msg {
            subject: "tls.foo".into(),
            sid: "1".into(),
            reply: None,
            payload: b"hello".to_vec(),
        }
    );
    client.send(b"PING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mtls_requires_trusted_client_certificate() {
    let pki = TestPki::new();
    let server = TestServer::with_config(tls_config(&pki, true, false)).await;

    let valid = client_config(&pki.ca_pem, Some((&pki.client_pem, &pki.client_key)));
    let (mut client, info) = TlsClient::connect(server.addr(), valid, false).await;
    assert_eq!(info["tls_required"], true);
    assert_eq!(info["tls_verify"], true);
    client
        .send(b"CONNECT {\"verbose\":true,\"headers\":true,\"protocol\":0}\r\n")
        .await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    client.send(b"PING\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Pong);

    let no_certificate = client_config(&pki.ca_pem, None);
    assert!(connection_rejected(server.addr(), no_certificate).await);
    let rogue_certificate = client_config(&pki.ca_pem, Some((&pki.rogue_pem, &pki.rogue_key)));
    assert!(connection_rejected(server.addr(), rogue_certificate).await);
    let untrusted_server = client_config(&pki.rogue_pem, None);
    assert!(connection_rejected(server.addr(), untrusted_server).await);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handshake_first_expects_tls_before_sending_info() {
    let pki = TestPki::new();
    let server = TestServer::with_config(tls_config(&pki, false, true)).await;

    let mut raw = TcpStream::connect(server.addr()).await.unwrap();
    let mut probe = [0u8; 1];
    assert!(
        tokio::time::timeout(Duration::from_millis(80), raw.read(&mut probe))
            .await
            .is_err(),
        "handshake-first server must not send plaintext INFO"
    );
    drop(raw);

    let config = client_config(&pki.ca_pem, None);
    let (mut client, info) = TlsClient::connect(server.addr(), config, true).await;
    assert_eq!(info["tls_required"], true);
    client
        .send(b"CONNECT {\"verbose\":true,\"pedantic\":false,\"headers\":true,\"protocol\":0}\r\n")
        .await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    client.send(b"SUB first 1\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    client.send(b"PUB first 2\r\nok\r\n").await;
    assert_eq!(client.read_frame().await, Frame::Ok);
    assert_eq!(
        client.read_frame().await,
        Frame::Msg {
            subject: "first".into(),
            sid: "1".into(),
            reply: None,
            payload: b"ok".to_vec(),
        }
    );
    server.shutdown().await;
}
