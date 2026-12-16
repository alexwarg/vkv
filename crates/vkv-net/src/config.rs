//! Settings of an endpoint and its sessions.

use std::time::Duration;

#[derive(Debug, Clone)]
pub struct NetConfig {
    pub handshake_timeout: Duration,
    /// Rekey the transport keys after this time.
    pub rekey_after: Duration,
    /// ... or after this many messages.
    pub rekey_after_messages: u64,
    /// Close a session at this age; the next connect does a new handshake with fresh ephemeral
    /// keys.
    pub reject_after: Duration,
    /// Largest message (after reassembly).
    pub max_message: usize,
    /// Handshakes per source IP: burst and refill per second.
    pub handshake_burst: u32,
    pub handshakes_per_sec: u32,
    pub max_concurrent_handshakes: usize,
}

impl Default for NetConfig {
    fn default() -> Self {
        Self {
            handshake_timeout: Duration::from_secs(5),
            rekey_after: Duration::from_secs(120),
            rekey_after_messages: 1 << 60,
            reject_after: Duration::from_secs(24 * 3600),
            max_message: 64 * 1024 * 1024,
            handshake_burst: 20,
            handshakes_per_sec: 10,
            max_concurrent_handshakes: 128,
        }
    }
}
