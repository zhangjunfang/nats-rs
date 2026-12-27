use std::fs::File;
use std::io::{self, BufReader};
use std::path::Path;
use std::sync::Arc;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig as RustlsServerConfig};
use sha2::{Digest, Sha256};
use tokio_rustls::TlsAcceptor;

use crate::config::{TlsConfig, TlsMinVersion};

#[derive(Clone)]
pub struct BuiltTls {
    pub acceptor: TlsAcceptor,
    pub handshake_first: bool,
    /// Upstream `TLSHandshakeFirstFallback`; zero requires TLS before INFO.
    pub handshake_first_fallback: std::time::Duration,
    pub timeout: std::time::Duration,
    pub verify_client: bool,
    pub pinned_certs: Vec<String>,
}

/// Upstream `matchesPinnedCert` hashes the client certificate's DER-encoded
/// SubjectPublicKeyInfo with SHA256 and requires the lowercase hex key ID to
/// be present in the configured pin set.
pub fn pinned_certificate_matches(pinned: &[String], certificate_der: Option<&[u8]>) -> bool {
    if pinned.is_empty() {
        return true;
    }
    let Some(certificate_der) = certificate_der else {
        return false;
    };
    let Ok((_, certificate)) = x509_parser::parse_x509_certificate(certificate_der) else {
        return false;
    };
    let digest = Sha256::digest(certificate.tbs_certificate.subject_pki.raw);
    let key_id: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    pinned.iter().any(|candidate| candidate == &key_id)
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
    let versions: &[&rustls::SupportedProtocolVersion] = match config.min_version {
        Some(TlsMinVersion::Tls13) => &[&rustls::version::TLS13],
        _ => &[&rustls::version::TLS12, &rustls::version::TLS13],
    };
    let builder = RustlsServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(versions)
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
        handshake_first_fallback: config.handshake_first_fallback,
        timeout: config.timeout,
        verify_client,
        pinned_certs: config.pinned_certs.clone(),
    })
}
