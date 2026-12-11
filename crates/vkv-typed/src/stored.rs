//! Test helper: a value's bytes as the store holds them, at every place a value can start.

use bytes::Bytes;
use vkv_core::Val;
use vkv_core::block::{EXTERNAL_MIN, Kv};

/// `bytes` stored as values the ways a block holds them: inline after keys of 0 to 16 bytes
/// (the value starts at every offset modulo the block's alignment), and, padded to an external
/// size, in a buffer the block keeps, at an odd offset into it. Each with how it was stored.
pub(crate) fn stored(bytes: &[u8]) -> Vec<(String, Val)> {
    let mut out: Vec<(String, Val)> = (0..=16)
        .map(|n| {
            let kv = Kv::new(&vec![b'k'; n][..], bytes);
            assert!(bytes.len() >= EXTERNAL_MIN || !kv.is_external());
            (format!("after a key of {n} bytes"), kv.val())
        })
        .collect();
    // an external buffer whose value starts one byte in
    let mut buf = vec![0u8; 1 + bytes.len().max(EXTERNAL_MIN)];
    buf[1..=bytes.len()].copy_from_slice(bytes);
    let shared = Bytes::from(buf).slice(1..=bytes.len());
    let val = Val::new(shared);
    if bytes.len() >= EXTERNAL_MIN {
        assert!(val.is_external());
    }
    out.push(("in a buffer, one byte in".into(), val));
    out
}
