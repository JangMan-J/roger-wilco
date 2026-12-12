//! Strict RFC 8032 §5.1.7 Ed25519 verification, zeroizing `KeyPair`, OS RNG,
//! and standard padded Base64 helpers (`protocol.md` §2).

use base64::Engine as _;
use ed25519_dalek::{Signature, Signer as _, SigningKey, VerifyingKey};
use std::io;
use zeroize::Zeroize;

#[derive(Clone)]
pub struct KeyPair {
    secret: [u8; 32],
    public: [u8; 32],
}

impl Drop for KeyPair {
    fn drop(&mut self) {
        self.secret.zeroize();
    }
}

impl KeyPair {
    pub fn from_secret_bytes(secret: [u8; 32]) -> Self {
        let sk = SigningKey::from_bytes(&secret);
        let public = sk.verifying_key().to_bytes();
        Self { secret, public }
    }

    pub fn generate() -> io::Result<Self> {
        let mut secret = [0u8; 32];
        fill_os_random(&mut secret)?;
        let kp = Self::from_secret_bytes(secret);
        secret.zeroize();
        Ok(kp)
    }

    pub fn public_bytes(&self) -> [u8; 32] {
        self.public
    }

    pub fn as_secret_bytes(&self) -> &[u8; 32] {
        &self.secret
    }

    pub fn sign(&self, msg: &[u8]) -> [u8; 64] {
        SigningKey::from_bytes(&self.secret).sign(msg).to_bytes()
    }
}

/// Validate a 32-byte Ed25519 public key enforcing canonical point encoding
/// and rejecting small-order keys (`protocol.md` §2.4).
pub fn validate_public_key_strict(pk: &[u8; 32]) -> io::Result<VerifyingKey> {
    let vk = VerifyingKey::from_bytes(pk).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid Ed25519 public key point: {e}"),
        )
    })?;
    if vk.to_edwards().compress().as_bytes() != pk {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "non-canonical Ed25519 public key encoding",
        ));
    }
    if vk.is_weak() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "small-order Ed25519 public key rejected",
        ));
    }
    Ok(vk)
}

/// Verify an Ed25519 signature under RFC 8032 §5.1.7 strict rules:
/// canonical `A` and `R`, non-small-order `A` and `R`, and `S < L`.
pub fn verify_strict(pk: &[u8; 32], msg: &[u8], sig: &[u8; 64]) -> io::Result<()> {
    let vk = validate_public_key_strict(pk)?;
    let signature = Signature::from_bytes(sig);
    vk.verify_strict(msg, &signature).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Ed25519 strict verification failed: {e}"),
        )
    })
}

pub fn fill_os_random(dest: &mut [u8]) -> io::Result<()> {
    getrandom::fill(dest).map_err(|e| io::Error::other(format!("OS RNG failure: {e}")))
}

pub fn b64_encode(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

pub fn b64_decode(s: &str) -> io::Result<Vec<u8>> {
    base64::engine::general_purpose::STANDARD
        .decode(s)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("invalid base64: {e}")))
}

pub fn b64_decode_fixed<const N: usize>(s: &str) -> io::Result<[u8; N]> {
    let raw = b64_decode(s)?;
    raw.try_into().map_err(|v: Vec<u8>| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected {N} base64-decoded bytes, got {}", v.len()),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use roger_wire::sha256::hex_decode_fixed;

    #[test]
    fn rfc8032_test1_and_noncanonical_small_order_rejections() {
        // RFC 8032 §7.1 TEST 1 (empty message).
        let sk = hex_decode_fixed::<32>(
            "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60",
        )
        .unwrap();
        let expected_pk = hex_decode_fixed::<32>(
            "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a",
        )
        .unwrap();
        let expected_sig = hex_decode_fixed::<64>(
            "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155\
             5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b",
        )
        .unwrap();
        let kp = KeyPair::from_secret_bytes(sk);
        assert_eq!(kp.public_bytes(), expected_pk);
        assert_eq!(kp.sign(b""), expected_sig);
        verify_strict(&expected_pk, b"", &expected_sig).unwrap();
        assert!(verify_strict(&expected_pk, b"x", &expected_sig).is_err());

        // All 38 non-canonical y in [p, 2^255) (p = 2^255 - 19) with sign 0 or 1
        // plus negative-zero identity (y = 1, sign = 1) must be rejected.
        let mut neg_zero_id = [0u8; 32];
        neg_zero_id[0] = 1;
        neg_zero_id[31] = 0x80;
        assert!(validate_public_key_strict(&neg_zero_id).is_err());
        for k in 0u8..19 {
            let mut y_noncanon = [0xffu8; 32];
            y_noncanon[0] = 0xed_u8.wrapping_add(k); // 2^255 - 19 + k
            y_noncanon[31] = 0x7f;
            for sign in [0u8, 0x80] {
                let mut candidate = y_noncanon;
                candidate[31] |= sign;
                assert!(validate_public_key_strict(&candidate).is_err());
                assert!(verify_strict(&candidate, b"", &expected_sig).is_err());
            }
        }

        // Small-order identity public key (y = 1, sign = 0).
        let mut small_order_pk = [0u8; 32];
        small_order_pk[0] = 1;
        assert!(validate_public_key_strict(&small_order_pk).is_err());

        // Small-order R in signature.
        let mut bad_r_sig = expected_sig;
        bad_r_sig[..32].copy_from_slice(&small_order_pk);
        assert!(verify_strict(&expected_pk, b"", &bad_r_sig).is_err());

        // Exact group order S == L rejected (L = 2^252 + 27742317777372353535851937790883648493).
        let l_le = hex_decode_fixed::<32>(
            "edd3f55c1a631258d69cf7a2def9de1400000000000000000000000000000010",
        )
        .unwrap();
        let mut s_eq_l_sig = expected_sig;
        s_eq_l_sig[32..64].copy_from_slice(&l_le);
        assert!(verify_strict(&expected_pk, b"", &s_eq_l_sig).is_err());
    }
}
