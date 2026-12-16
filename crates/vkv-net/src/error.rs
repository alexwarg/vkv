//! Errors, and why handshakes fail.

use std::fmt;
use std::io;

/// Why a handshake failed, for metrics (`handshake_failures_total{reason}`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum HandshakeFailure {
    UnknownKey,
    /// The PSK did not match (or the peer closed before confirming).
    BadPsk,
    IdentityMismatch,
    Replay,
    Decrypt,
    Malformed,
    Timeout,
    RateLimited,
    Io,
    /// TLS: the peer's certificate was rejected (not pinned, not from a trusted CA, a name
    /// that is not allowed).
    Certificate,
    /// TLS: any other failure of the handshake.
    Tls,
}

impl HandshakeFailure {
    pub fn as_str(&self) -> &'static str {
        match self {
            HandshakeFailure::UnknownKey => "unknown_key",
            HandshakeFailure::BadPsk => "bad_psk",
            HandshakeFailure::IdentityMismatch => "identity_mismatch",
            HandshakeFailure::Replay => "replay",
            HandshakeFailure::Decrypt => "decrypt",
            HandshakeFailure::Malformed => "malformed",
            HandshakeFailure::Timeout => "timeout",
            HandshakeFailure::RateLimited => "rate_limited",
            HandshakeFailure::Io => "io",
            HandshakeFailure::Certificate => "certificate",
            HandshakeFailure::Tls => "tls",
        }
    }
}

#[derive(Debug)]
#[non_exhaustive]
pub enum NetError {
    Io(io::Error),
    UnknownPeer(String),
    Handshake(HandshakeFailure),
    /// The session reached `reject_after`.
    Expired,
    Decrypt,
    Protocol(&'static str),
    TooLarge,
    Closed,
}

impl fmt::Display for NetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NetError::Io(e) => write!(f, "io: {e}"),
            NetError::UnknownPeer(p) => write!(f, "no peer named {p:?}"),
            NetError::Handshake(r) => write!(f, "handshake failed: {}", r.as_str()),
            NetError::Expired => f.write_str("session expired"),
            NetError::Decrypt => f.write_str("message failed to decrypt"),
            NetError::Protocol(m) => write!(f, "protocol error: {m}"),
            NetError::TooLarge => f.write_str("message too large"),
            NetError::Closed => f.write_str("session closed"),
        }
    }
}

impl std::error::Error for NetError {}

impl From<io::Error> for NetError {
    fn from(e: io::Error) -> Self {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            NetError::Closed
        } else {
            NetError::Io(e)
        }
    }
}

pub(crate) type Result<T, E = NetError> = std::result::Result<T, E>;
