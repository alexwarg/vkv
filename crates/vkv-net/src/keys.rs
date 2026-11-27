//! X25519 keys and pre-shared keys, as 32 bytes in standard base64.

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use snow::params::DHChoice;
use snow::resolvers::{CryptoResolver, DefaultResolver};
use std::fmt;
use zeroize::{Zeroize, ZeroizeOnDrop};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyError {
    Base64,
    Length,
}

impl fmt::Display for KeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            KeyError::Base64 => "key is not valid base64",
            KeyError::Length => "key must be 32 bytes",
        })
    }
}

impl std::error::Error for KeyError {}

fn decode32(s: &str) -> Result<[u8; 32], KeyError> {
    let raw = B64.decode(s.trim()).map_err(|_| KeyError::Base64)?;
    raw.try_into().map_err(|_| KeyError::Length)
}

/// A static X25519 private key. Zeroized on drop, never printed.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct PrivateKey([u8; 32]);

impl PrivateKey {
    /// A new random key (`vkv-cli genkey`).
    pub fn generate() -> Self {
        let mut pair = snow::Builder::new(crate::session::PATTERN.parse().expect("valid pattern"))
            .generate_keypair()
            .expect("the OS random number generator works");
        let key = PrivateKey(
            pair.private[..]
                .try_into()
                .expect("X25519 keys are 32 bytes"),
        );
        pair.private.zeroize();
        key
    }

    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        PrivateKey(bytes)
    }

    pub fn from_base64(s: &str) -> Result<Self, KeyError> {
        decode32(s).map(PrivateKey)
    }

    pub fn to_base64(&self) -> String {
        B64.encode(self.0)
    }

    pub fn public_key(&self) -> PublicKey {
        // snow's X25519, as the handshake uses it
        let mut dh = DefaultResolver
            .resolve_dh(&DHChoice::Curve25519)
            .expect("snow is built with X25519");
        dh.set(&self.0);
        PublicKey(dh.pubkey().try_into().expect("X25519 keys are 32 bytes"))
    }

    pub(crate) fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for PrivateKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "PrivateKey(<redacted>, public {})",
            self.public_key().fingerprint()
        )
    }
}

/// A static X25519 public key: the identity of a node.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PublicKey([u8; 32]);

impl PublicKey {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        PublicKey(bytes)
    }

    pub fn from_base64(s: &str) -> Result<Self, KeyError> {
        decode32(s).map(PublicKey)
    }

    pub fn to_base64(&self) -> String {
        B64.encode(self.0)
    }

    /// Short, log-friendly form: the first 8 base64 characters.
    pub fn fingerprint(&self) -> String {
        self.to_base64()[..8].to_string()
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for PublicKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PublicKey({})", self.fingerprint())
    }
}

impl fmt::Display for PublicKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_base64())
    }
}

/// An optional 32-byte pre-shared key, mixed into the handshake at `psk2`. Zeroized on drop.
#[derive(Clone, Zeroize, ZeroizeOnDrop, PartialEq, Eq)]
pub struct Psk([u8; 32]);

impl Psk {
    /// No PSK configured means an all-zero PSK: the handshake pattern stays the same.
    pub const NONE: Psk = Psk([0; 32]);

    /// A new random PSK (`vkv-cli genpsk`).
    pub fn generate() -> Self {
        let mut k = Psk([0; 32]);
        DefaultResolver
            .resolve_rng()
            .expect("snow is built with getrandom")
            .try_fill_bytes(&mut k.0)
            .expect("the OS random number generator works");
        k
    }

    pub fn from_base64(s: &str) -> Result<Self, KeyError> {
        decode32(s).map(Psk)
    }

    pub fn to_base64(&self) -> String {
        B64.encode(self.0)
    }

    pub(crate) fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for Psk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Psk(<redacted>)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_derivation() {
        let k = PrivateKey::generate();
        let again = PrivateKey::from_base64(&k.to_base64()).unwrap();
        assert_eq!(k.public_key(), again.public_key());
        let p = k.public_key();
        assert_eq!(PublicKey::from_base64(&p.to_base64()).unwrap(), p);
        assert_ne!(PrivateKey::generate().public_key(), p);
        assert!(!format!("{k:?}").contains(&k.to_base64()), "never printed");
    }

    #[test]
    fn matches_rfc7748_derivation() {
        // RFC 7748 §6.1 test vector (Alice)
        let alice = PrivateKey::from_bytes(
            *b"\x77\x07\x6d\x0a\x73\x18\xa5\x7d\x3c\x16\xc1\x72\x51\xb2\x66\x45\
               \xdf\x4c\x2f\x87\xeb\xc0\x99\x2a\xb1\x77\xfb\xa5\x1d\xb9\x2c\x2a",
        );
        assert_eq!(
            alice.public_key().as_bytes(),
            b"\x85\x20\xf0\x09\x89\x30\xa7\x54\x74\x8b\x7d\xdc\xb4\x3e\xf7\x5a\
               \x0d\xbf\x3a\x0d\x26\x38\x1a\xf4\xeb\xa4\xa9\x8e\xaa\x9b\x4e\x6a"
        );
    }

    #[test]
    fn bad_input() {
        assert_eq!(
            PublicKey::from_base64("not base64!").unwrap_err(),
            KeyError::Base64
        );
        assert_eq!(
            PublicKey::from_base64("AAAA").unwrap_err(),
            KeyError::Length
        );
    }
}
