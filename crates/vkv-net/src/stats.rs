//! Counters for monitoring.

use crate::error::HandshakeFailure;
use crate::transport::TransportStatus;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

/// Counters for monitoring.
#[derive(Debug, Default)]
pub struct NetStats {
    pub sessions_opened: AtomicU64,
    pub rekeys: AtomicU64,
    /// Sessions that run on kernel TLS (feature `ktls`).
    pub ktls_sessions: AtomicU64,
    failures: Mutex<HashMap<HandshakeFailure, u64>>,
}

impl NetStats {
    pub(crate) fn opened(&self) {
        self.sessions_opened.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(all(feature = "ktls", target_os = "linux"))]
    pub(crate) fn ktls_opened(&self) {
        self.ktls_sessions.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn rekeyed(&self) {
        self.rekeys.fetch_add(1, Ordering::Relaxed);
    }

    /// The counters as a node reports them, for a transport of `kind`.
    pub(crate) fn status(&self, kind: &str, identity: Option<String>) -> TransportStatus {
        TransportStatus {
            kind: kind.to_string(),
            identity,
            sessions_opened: self.sessions_opened.load(Ordering::Relaxed),
            rekeys: self.rekeys.load(Ordering::Relaxed),
            ktls_sessions: self.ktls_sessions.load(Ordering::Relaxed),
            handshake_failures: self
                .handshake_failures()
                .into_iter()
                .map(|(r, n)| (r.as_str().to_string(), n))
                .collect(),
        }
    }

    pub(crate) fn fail(&self, reason: HandshakeFailure) {
        *self.failures.lock().entry(reason).or_default() += 1;
    }

    pub fn handshake_failures(&self) -> Vec<(HandshakeFailure, u64)> {
        let mut v: Vec<_> = self.failures.lock().iter().map(|(k, v)| (*k, *v)).collect();
        v.sort();
        v
    }
}
