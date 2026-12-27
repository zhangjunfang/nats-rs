use std::fs::File;
use std::io::{self, BufReader};
use std::path::Path;
use std::sync::Arc;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig as RustlsServerConfig};
use tokio_rustls::TlsAcceptor;

use crate::config::TlsConfig;

#[derive(Clone)]
pub struct BuiltTls {
    pub acceptor: TlsAcceptor,
    pub handshake_first: bool,
    pub timeout: std::time::Duration,
    pub verify_client: bool,
}

fn load_certs(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    let certificates: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    if certificates.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("no certificates found in {}", path.display()),
        ));
    }
    Ok(certificates)
}

fn load_private_key(path: &Path) -> io::Result<PrivateKeyDer<'static>> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);
    rustls_pemfile::private_key(&mut reader)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("no private key found in {}", path.display()),
            )
        })
}

/// Build a rustls server configuration from the v0.4 TLS subset.
///
/// Supports server certificates, required or optional client-certificate
/// verification against a CA file (including verify_and_map's mandatory
/// client-certificate check), handshake timeout and TLS-handshake-first.
/// Cipher suites, curves, pinned certs, OCSP and deny lists are intentionally
/// out of scope.
pub fn build_tls(config: &TlsConfig) -> io::Result<BuiltTls> {
    let verify_client = config.verify_client || config.map;
    if verify_client && config.verify_optional {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cannot enable both required and optional client certificate verification",
        ));
    }
    let certificates = load_certs(&config.cert_file)?;
    let private_key = load_private_key(&config.key_file)?;
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = RustlsServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;

    let client_verifier = if verify_client || config.verify_optional {
        let ca_path = config.ca_file.as_deref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "TLS client verification requires --tlscacert / ca_file",
            )
        })?;
        let mut roots = RootCertStore::empty();
        for certificate in load_certs(ca_path)? {
            roots.add(certificate).map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("invalid client CA certificate: {error}"),
                )
            })?;
        }
        let verifier_builder =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone());
        let verifier_builder = if config.verify_optional {
            verifier_builder.allow_unauthenticated()
        } else {
            verifier_builder
        };
        Some(verifier_builder.build().map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unable to build client verifier: {error}"),
            )
        })?)
    } else {
        None
    };
    let server_config = if let Some(verifier) = client_verifier {
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certificates, private_key)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certificates, private_key)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
    };

    Ok(BuiltTls {
        acceptor: TlsAcceptor::from(Arc::new(server_config)),
        handshake_first: config.handshake_first,
        timeout: config.timeout,
        verify_client,
    })
}
