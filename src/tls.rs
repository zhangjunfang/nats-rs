use std::fs::File;
use std::io::{self, BufReader};
use std::path::Path;
use std::sync::Arc;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig as RustlsServerConfig};
use sha2::{Digest, Sha256};
use tokio_rustls::TlsAcceptor;

use crate::config::{TlsCipherSuite, TlsConfig, TlsMinVersion};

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

pub fn go_cipher_suite_name(suite: rustls::CipherSuite) -> Option<&'static str> {
    Some(match suite {
        rustls::CipherSuite::TLS13_AES_128_GCM_SHA256 => "TLS_AES_128_GCM_SHA256",
        rustls::CipherSuite::TLS13_AES_256_GCM_SHA384 => "TLS_AES_256_GCM_SHA384",
        rustls::CipherSuite::TLS13_CHACHA20_POLY1305_SHA256 => "TLS_CHACHA20_POLY1305_SHA256",
        rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256 => {
            "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"
        }
        rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384 => {
            "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384"
        }
        rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256 => {
            "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256"
        }
        rustls::CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 => {
            "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"
        }
        rustls::CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384 => {
            "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"
        }
        rustls::CipherSuite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256 => {
            "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256"
        }
        _ => return None,
    })
}

pub struct TlsPeerCertInfo {
    pub subject: String,
    pub spki_sha256: String,
    pub cert_sha256: String,
}

/// Mirrors upstream `makePeerCerts`: Go pkix.Name.String subject plus
/// lowercase SHA256 hex for SPKI and full DER certificate.
pub fn tls_peer_cert_info(certificate_der: &[u8]) -> Option<TlsPeerCertInfo> {
    let (_, certificate) = x509_parser::parse_x509_certificate(certificate_der).ok()?;
    let spki = Sha256::digest(certificate.tbs_certificate.subject_pki.raw);
    let cert = Sha256::digest(certificate_der);
    Some(TlsPeerCertInfo {
        subject: certificate.subject().to_string(),
        spki_sha256: spki.iter().map(|byte| format!("{byte:02x}")).collect(),
        cert_sha256: cert.iter().map(|byte| format!("{byte:02x}")).collect(),
    })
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

fn rustls_cipher_suite_id(suite: TlsCipherSuite) -> rustls::CipherSuite {
    use rustls::CipherSuite as Cipher;
    match suite {
        TlsCipherSuite::Tls13Aes128GcmSha256 => Cipher::TLS13_AES_128_GCM_SHA256,
        TlsCipherSuite::Tls13Aes256GcmSha384 => Cipher::TLS13_AES_256_GCM_SHA384,
        TlsCipherSuite::Tls13Chacha20Poly1305Sha256 => Cipher::TLS13_CHACHA20_POLY1305_SHA256,
        TlsCipherSuite::EcdheEcdsaAes128GcmSha256 => {
            Cipher::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
        }
        TlsCipherSuite::EcdheEcdsaAes256GcmSha384 => {
            Cipher::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
        }
        TlsCipherSuite::EcdheEcdsaChacha20Poly1305Sha256 => {
            Cipher::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256
        }
        TlsCipherSuite::EcdheRsaAes128GcmSha256 => Cipher::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
        TlsCipherSuite::EcdheRsaAes256GcmSha384 => Cipher::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
        TlsCipherSuite::EcdheRsaChacha20Poly1305Sha256 => {
            Cipher::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256
        }
    }
}

fn go_ordered_ring_cipher_suites() -> Vec<rustls::SupportedCipherSuite> {
    use rustls::crypto::ring::cipher_suite as suites;
    vec![
        suites::TLS13_AES_128_GCM_SHA256,
        suites::TLS13_AES_256_GCM_SHA384,
        suites::TLS13_CHACHA20_POLY1305_SHA256,
        // Go's AES-GCM-preferred TLS 1.2 preference order for the AEAD suites
        // that rustls ring supports.
        suites::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
        suites::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
        suites::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
        suites::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
        suites::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
        suites::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
    ]
}

/// Build a rustls server configuration from the v0.4 TLS subset.
///
/// Supports server certificates, required or optional client-certificate
/// verification against a CA file (including verify_and_map's mandatory
/// client-certificate check), handshake timeout, TLS-handshake-first and the
/// upstream AEAD TLS 1.2 cipher-suite names supported by rustls ring. CBC and
/// insecure suites, curves, OCSP and deny lists are intentionally out of scope.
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
    let mut provider = rustls::crypto::ring::default_provider();
    provider.cipher_suites = go_ordered_ring_cipher_suites();
    if let Some(selected) = config.cipher_suites.as_ref() {
        let selected_ids: Vec<rustls::CipherSuite> = selected
            .iter()
            .copied()
            .map(rustls_cipher_suite_id)
            .collect();
        // Go's tls.Config.CipherSuites only controls TLS 1.2; TLS 1.3 suites
        // stay at the implementation defaults. Keep every rustls TLS 1.3 suite
        // and filter only the configured TLS 1.2 suites.
        provider.cipher_suites.retain(|suite| {
            matches!(suite, rustls::SupportedCipherSuite::Tls13(_))
                || selected_ids.contains(&suite.suite())
        });
    }
    let provider = Arc::new(provider);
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
    let mut server_config = if let Some(verifier) = client_verifier {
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
    // Go's crypto/tls ignores client cipher-suite order and selects from its
    // own preference list. Match that behavior with the Go-ordered provider.
    server_config.ignore_client_order = true;

    Ok(BuiltTls {
        acceptor: TlsAcceptor::from(Arc::new(server_config)),
        handshake_first: config.handshake_first,
        handshake_first_fallback: config.handshake_first_fallback,
        timeout: config.timeout,
        verify_client,
        pinned_certs: config.pinned_certs.clone(),
    })
}
