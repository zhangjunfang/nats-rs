//! NKey public-key validation and nonce-signature verification helpers.
//!
//! The supported authentication subset is a configured public user NKey
//! (`U...`) with an Ed25519 signature over the per-connection INFO nonce.
//! JWT/operator authentication is intentionally not implemented here.

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use nkeys::{KeyPair, KeyPairType};
use rand::RngCore;

/// Upstream `nonceRawLen`; base64url without padding encodes 11 bytes to 15 chars.
pub const NONCE_RAW_LEN: usize = 11;

/// Generate an upstream-compatible 15-character unpadded base64url nonce.
pub fn generate_nonce() -> String {
    let mut raw = [0u8; NONCE_RAW_LEN];
    rand::thread_rng().fill_bytes(&mut raw);
    URL_SAFE_NO_PAD.encode(raw)
}

/// True when the value is a valid encoded public NKey of user type (`U...`).
pub fn is_valid_user_public_key(value: &str) -> bool {
    KeyPair::from_public_key(value)
        .is_ok_and(|key_pair| key_pair.key_pair_type() == KeyPairType::User)
}

/// Verify an Ed25519 signature over the INFO nonce using a public user NKey.
///
/// Accepts unpadded base64url (the encoding sent by official nats.rs) and
/// standard base64 (upstream's fallback when decoding `CONNECT.sig`).
pub fn verify_user_signature(public_key: &str, nonce: &str, signature: &str) -> bool {
    let Ok(key_pair) = KeyPair::from_public_key(public_key) else {
        return false;
    };
    if key_pair.key_pair_type() != KeyPairType::User {
        return false;
    }
    let Ok(signature) = URL_SAFE_NO_PAD
        .decode(signature)
        .or_else(|_| STANDARD.decode(signature))
    else {
        return false;
    };
    key_pair.verify(nonce.as_bytes(), &signature).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_keys_validate_and_signatures_verify() {
        let key_pair = KeyPair::new_user();
        let public_key = key_pair.public_key();
        let nonce = generate_nonce();
        assert_eq!(nonce.len(), 15);
        assert!(is_valid_user_public_key(&public_key));
        let signature = URL_SAFE_NO_PAD.encode(key_pair.sign(nonce.as_bytes()).unwrap());
        assert!(verify_user_signature(&public_key, &nonce, &signature));
        let standard = STANDARD.encode(key_pair.sign(nonce.as_bytes()).unwrap());
        assert!(verify_user_signature(&public_key, &nonce, &standard));
        assert!(!verify_user_signature(
            &public_key,
            "different-nonce",
            &signature
        ));
        assert!(!verify_user_signature(&public_key, &nonce, "not-base64"));
    }

    #[test]
    fn rejects_non_user_and_malformed_public_keys() {
        let server = KeyPair::new_server();
        assert!(!is_valid_user_public_key(&server.public_key()));
        assert!(!is_valid_user_public_key("U"));
        assert!(!is_valid_user_public_key("not-a-key"));
        let user = KeyPair::new_user();
        let mut corrupted = user.public_key().into_bytes();
        corrupted[10] = if corrupted[10] == b'A' { b'B' } else { b'A' };
        assert!(!is_valid_user_public_key(
            &String::from_utf8(corrupted).unwrap()
        ));
    }
}
