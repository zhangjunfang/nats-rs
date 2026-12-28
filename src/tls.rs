use std::fs::File;
use std::io::{self, BufReader};
use std::path::Path;
use std::sync::Arc;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig as RustlsServerConfig};
use sha2::{Digest, Sha256};
use tokio_rustls::TlsAcceptor;
use x509_parser::der_parser::asn1_rs::Tag;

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

fn go_attribute_string(attribute: &x509_parser::x509::AttributeTypeAndValue<'_>) -> Option<String> {
    let value = attribute.attr_value();
    match value.tag() {
        // Go's x509 parser treats T61String as Latin-1.
        Tag::T61String => Some(value.data.iter().map(|byte| char::from(*byte)).collect()),
        Tag::PrintableString | Tag::Utf8String | Tag::Ia5String | Tag::NumericString => {
            std::str::from_utf8(value.data).ok().map(str::to_owned)
        }
        Tag::BmpString => {
            if value.data.len() % 2 != 0 {
                return None;
            }
            let mut decoded = String::new();
            for chunk in value.data.chunks_exact(2) {
                let code_unit = u16::from_be_bytes([chunk[0], chunk[1]]);
                decoded.push(char::from_u32(u32::from(code_unit))?);
            }
            Some(decoded)
        }
        _ => None,
    }
}

fn go_escape_rdn_value(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    let length = value.len();
    for (offset, character) in value.char_indices() {
        let escape = match character {
            ',' | '+' | '"' | '\\' | '<' | '>' | ';' => true,
            ' ' => offset == 0 || offset == length - 1,
            '#' => offset == 0,
            _ => false,
        };
        if escape {
            escaped.push('\\');
        }
        escaped.push(character);
    }
    escaped
}

/// Formats a parsed certificate subject like Go's `pkix.Name` helpers.
///
/// Go flattens RDN sets into typed fields, then `ToRDNSequence` orders those
/// fields as C, ST, L, STREET, POSTALCODE, O, OU, CN, SERIALNUMBER and
/// finally ExtraNames. `RDNSequence.String` reverses that sequence, so the
/// visible order is SERIALNUMBER, CN, OU, O, POSTALCODE, STREET, L, ST, C.
/// `include_unknown` selects between `pkix.Name.String` (which surfaces
/// non-standard parsed attributes in reverse certificate order) and
/// `ToRDNSequence().String` (which only carries the typed standard fields).
/// The `attributeTypeNames` mapping uses Go's spellings.
fn go_name_string(subject: &x509_parser::x509::X509Name<'_>, include_unknown: bool) -> String {
    let mut country = Vec::new();
    let mut province = Vec::new();
    let mut locality = Vec::new();
    let mut street = Vec::new();
    let mut postal_code = Vec::new();
    let mut organization = Vec::new();
    let mut organizational_unit = Vec::new();
    let mut common_name = String::new();
    let mut serial_number = String::new();
    let mut unknown = Vec::new();
    for attribute in subject.iter_attributes() {
        let oid = attribute.attr_type().to_id_string();
        let Some(value) = go_attribute_string(attribute) else {
            continue;
        };
        match oid.as_str() {
            "2.5.4.6" => country.push(value),
            "2.5.4.8" => province.push(value),
            "2.5.4.7" => locality.push(value),
            "2.5.4.9" => street.push(value),
            "2.5.4.17" => postal_code.push(value),
            "2.5.4.10" => organization.push(value),
            "2.5.4.11" => organizational_unit.push(value),
            "2.5.4.3" => common_name = value,
            "2.5.4.5" => serial_number = value,
            _ => {
                if include_unknown {
                    unknown.push((oid, value));
                }
            }
        }
    }

    // This is Go's pre-reversal RDN sequence: unknown attributes first as
    // individual RDNs, then the standard fields in ToRDNSequence order.
    let mut rdns: Vec<Vec<(String, String)>> = unknown
        .into_iter()
        .map(|(oid, value)| vec![(oid, value)])
        .collect();
    if !country.is_empty() {
        rdns.push(
            country
                .into_iter()
                .map(|value| ("C".to_owned(), value))
                .collect(),
        );
    }
    if !province.is_empty() {
        rdns.push(
            province
                .into_iter()
                .map(|value| ("ST".to_owned(), value))
                .collect(),
        );
    }
    if !locality.is_empty() {
        rdns.push(
            locality
                .into_iter()
                .map(|value| ("L".to_owned(), value))
                .collect(),
        );
    }
    if !street.is_empty() {
        rdns.push(
            street
                .into_iter()
                .map(|value| ("STREET".to_owned(), value))
                .collect(),
        );
    }
    if !postal_code.is_empty() {
        rdns.push(
            postal_code
                .into_iter()
                .map(|value| ("POSTALCODE".to_owned(), value))
                .collect(),
        );
    }
    if !organization.is_empty() {
        rdns.push(
            organization
                .into_iter()
                .map(|value| ("O".to_owned(), value))
                .collect(),
        );
    }
    if !organizational_unit.is_empty() {
        rdns.push(
            organizational_unit
                .into_iter()
                .map(|value| ("OU".to_owned(), value))
                .collect(),
        );
    }
    if !common_name.is_empty() {
        rdns.push(vec![("CN".to_owned(), common_name)]);
    }
    if !serial_number.is_empty() {
        rdns.push(vec![("SERIALNUMBER".to_owned(), serial_number)]);
    }

    let mut rendered = String::new();
    for (rdn_index, rdn) in rdns.iter().rev().enumerate() {
        if rdn_index > 0 {
            rendered.push(',');
        }
        for (attribute_index, (name, value)) in rdn.iter().enumerate() {
            if attribute_index > 0 {
                rendered.push('+');
            }
            rendered.push_str(name);
            rendered.push('=');
            rendered.push_str(&go_escape_rdn_value(value));
        }
    }
    rendered
}

/// Upstream `ConnInfo` uses Go `x509.Certificate.Subject.String()`.
pub(crate) fn go_subject_string(subject: &x509_parser::x509::X509Name<'_>) -> String {
    go_name_string(subject, true)
}

/// Upstream TLS-map auth uses `cert.Subject.ToRDNSequence().String()`, which
/// excludes non-standard attributes retained only in `Subject.Names`.
pub(crate) fn go_rdn_sequence_string(subject: &x509_parser::x509::X509Name<'_>) -> String {
    go_name_string(subject, false)
}

/// Mirrors upstream `makePeerCerts`: Go pkix.Name.String subject plus
/// lowercase SHA256 hex for SPKI and full DER certificate.
pub fn tls_peer_cert_info(certificate_der: &[u8]) -> Option<TlsPeerCertInfo> {
    let (_, certificate) = x509_parser::parse_x509_certificate(certificate_der).ok()?;
    let spki = Sha256::digest(certificate.tbs_certificate.subject_pki.raw);
    let cert = Sha256::digest(certificate_der);
    Some(TlsPeerCertInfo {
        subject: go_subject_string(certificate.subject()),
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

#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{CertificateParams, DnType, KeyPair};

    #[test]
    fn go_subject_string_orders_escapes_and_renders_unknown_rdns() {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params
            .distinguished_name
            .push(DnType::CommonName, "alice-complex");
        params.distinguished_name.push(DnType::CountryName, "US");
        params
            .distinguished_name
            .push(DnType::CustomDnType(vec![1, 2, 3, 4, 5]), "custom-one");
        params
            .distinguished_name
            .push(DnType::OrganizationName, "NATS, \"Org\" + A\\B <x> ; #tag ");
        params
            .distinguished_name
            .push(DnType::CustomDnType(vec![2, 5, 4, 5]), "SN-123");
        params
            .distinguished_name
            .push(DnType::StateOrProvinceName, "State");
        params.distinguished_name.push(DnType::LocalityName, "City");
        params
            .distinguished_name
            .push(DnType::CustomDnType(vec![2, 5, 4, 9]), "Main Street");
        params
            .distinguished_name
            .push(DnType::CustomDnType(vec![2, 5, 4, 17]), "12345");
        params
            .distinguished_name
            .push(DnType::OrganizationalUnitName, "Unit");
        params
            .distinguished_name
            .push(DnType::CustomDnType(vec![1, 2, 3, 4, 6]), "custom-two");
        let certificate = params.self_signed(&key).unwrap();
        let info = tls_peer_cert_info(certificate.der()).unwrap();
        assert_eq!(
            info.subject,
            "SERIALNUMBER=SN-123,CN=alice-complex,OU=Unit,O=NATS\\, \\\"Org\\\" \\+ A\\\\B \\<x\\> \\; #tag\\ ,POSTALCODE=12345,STREET=Main Street,L=City,ST=State,C=US,1.2.3.4.6=custom-two,1.2.3.4.5=custom-one"
        );
        let (_, parsed) = x509_parser::parse_x509_certificate(certificate.der()).unwrap();
        assert_eq!(
            go_rdn_sequence_string(parsed.subject()),
            "SERIALNUMBER=SN-123,CN=alice-complex,OU=Unit,O=NATS\\, \\\"Org\\\" \\+ A\\\\B \\<x\\> \\; #tag\\ ,POSTALCODE=12345,STREET=Main Street,L=City,ST=State,C=US"
        );
    }
}
