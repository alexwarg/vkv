//! Counters for monitoring.

use crate::error::HandshakeFailure;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

/// Counters for monitoring.
#[derive(Debug, Default)]
pub struct NetStats {
    pub sessions_opened: AtomicU64,
    pub rekeys: AtomicU64,
    failures: Mutex<HashMap<HandshakeFailure, u64>>,
}

impl NetStats {
    pub(crate) fn opened(&self) {
        self.sessions_opened.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn rekeyed(&self) {
        self.rekeys.fetch_add(1, Ordering::Relaxed);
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
