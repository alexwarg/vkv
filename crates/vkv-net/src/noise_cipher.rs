//! The cipher of a Noise session after the handshake: `ChaChaPoly` as the Noise specification
//! defines it (nonce, rekeying), on the keys of snow's split. snow makes the handshake; the
//! frames are encrypted here, with no pass over a message besides the cipher's own when it
//! comes in a buffer with head and tail room:
//!
//! - sending encrypts the message in its own buffer ([`MsgBuf`](crate::MsgBuf)), whose head
//!   room takes the first frame's header (noise.rs). The AEADs take the plaintext in one
//!   piece; aws-lc-rs could take it apart (`extra_in`), but encrypts that part without its
//!   assembly, several times slower.
//! - receiving decrypts from the read buffer straight into the message's own buffer.
//!
//! aws-lc-rs with the feature `noise-aws`, else the `chacha20poly1305` crate (the one snow
//! uses itself).

use zeroize::Zeroize;

pub(crate) const KEY: usize = 32;
pub(crate) const TAG: usize = 16;

/// The nonce as Noise defines it for `ChaChaPoly`: 32 zero bits, then the counter little-endian.
fn nonce_bytes(n: u64) -> [u8; 12] {
    let mut bytes = [0u8; 12];
    bytes[4..].copy_from_slice(&n.to_le_bytes());
    bytes
}

/// The key of one direction.
pub(crate) struct Key(Inner);

#[derive(Debug)]
pub(crate) struct Decrypt;

impl Key {
    pub(crate) fn new(bytes: &[u8; KEY]) -> Self {
        Key(Inner::new(bytes))
    }

    /// Encrypts `text` in place and returns its tag.
    pub(crate) fn seal_in_place(&self, n: u64, text: &mut [u8]) -> [u8; TAG] {
        self.0.encrypt_in_place(n, text)
    }

    /// Appends the ciphertext of `header` followed by `body`, and the tag, to `out`.
    #[cfg(test)]
    pub(crate) fn seal(&self, n: u64, header: &[u8], body: &[u8], out: &mut Vec<u8>) {
        let start = out.len();
        out.reserve(header.len() + body.len() + TAG);
        out.extend_from_slice(header);
        out.extend_from_slice(body);
        let tag = self.0.encrypt_in_place(n, &mut out[start..]);
        out.extend_from_slice(&tag);
    }

    /// Decrypts `frame` (the ciphertext and the tag) into `out`, as long as the plaintext.
    pub(crate) fn open(&self, n: u64, frame: &[u8], out: &mut [u8]) -> Result<(), Decrypt> {
        let (text, tag) = frame.split_last_chunk::<TAG>().ok_or(Decrypt)?;
        if text.len() != out.len() {
            return Err(Decrypt);
        }
        self.0.open(n, text, tag, out)
    }

    /// Noise's `REKEY`: the first 32 bytes of 32 zero bytes encrypted with the nonce 2^64-1.
    pub(crate) fn rekey(&mut self) {
        let mut next = [0u8; KEY];
        // the ciphertext only, not the tag
        self.0.encrypt_in_place(u64::MAX, &mut next);
        self.0 = Inner::new(&next);
        next.zeroize();
    }
}

#[cfg(feature = "noise-aws")]
mod backend {
    use super::{Decrypt, KEY, TAG, nonce_bytes};
    use aws_lc_rs::aead::{Aad, CHACHA20_POLY1305, LessSafeKey, Nonce, UnboundKey};

    /// aws-lc-rs wipes the key when it is dropped.
    pub(super) struct Inner(LessSafeKey);

    fn nonce(n: u64) -> Nonce {
        Nonce::assume_unique_for_key(nonce_bytes(n))
    }

    impl Inner {
        pub(super) fn new(bytes: &[u8; KEY]) -> Self {
            Inner(LessSafeKey::new(
                UnboundKey::new(&CHACHA20_POLY1305, bytes)
                    .expect("ChaCha20-Poly1305 keys are 32 bytes"),
            ))
        }

        pub(super) fn open(
            &self,
            n: u64,
            text: &[u8],
            tag: &[u8; TAG],
            out: &mut [u8],
        ) -> Result<(), Decrypt> {
            self.0
                .open_separate_gather(nonce(n), Aad::empty(), text, tag, out)
                .map_err(|_| Decrypt)
        }

        pub(super) fn encrypt_in_place(&self, n: u64, buf: &mut [u8]) -> [u8; TAG] {
            let tag = self
                .0
                .seal_in_place_separate_tag(nonce(n), Aad::empty(), buf)
                .expect("a frame is far below the cipher's limit");
            tag.as_ref()
                .try_into()
                .expect("ChaCha20-Poly1305 tags are 16 bytes")
        }
    }
}

#[cfg(not(feature = "noise-aws"))]
mod backend {
    use super::{Decrypt, KEY, TAG, nonce_bytes};
    use chacha20poly1305::aead::inout::InOutBuf;
    use chacha20poly1305::{AeadInOut, ChaCha20Poly1305, KeyInit};

    /// Zeroized on drop (the crate's feature `zeroize`).
    pub(super) struct Inner(ChaCha20Poly1305);

    impl Inner {
        pub(super) fn new(bytes: &[u8; KEY]) -> Self {
            Inner(ChaCha20Poly1305::new(bytes.into()))
        }

        pub(super) fn open(
            &self,
            n: u64,
            text: &[u8],
            tag: &[u8; TAG],
            out: &mut [u8],
        ) -> Result<(), Decrypt> {
            let buf = InOutBuf::new(text, out).map_err(|_| Decrypt)?;
            self.0
                .decrypt_inout_detached(&nonce_bytes(n).into(), &[], buf, tag.into())
                .map_err(|_| Decrypt)
        }

        pub(super) fn encrypt_in_place(&self, n: u64, buf: &mut [u8]) -> [u8; TAG] {
            self.0
                .encrypt_inout_detached(&nonce_bytes(n).into(), &[], buf.into())
                .expect("a frame is far below the cipher's limit")
                .into()
        }
    }
}

use backend::Inner;

#[cfg(test)]
mod tests {
    use super::*;
    use snow::params::NoiseParams;

    /// Our side's keys (send, receive) and snow's transport state of the peer, after a handshake
    /// between two snow peers: the initiator's split goes to us.
    fn session() -> (Key, Key, snow::StatelessTransportState) {
        let params: NoiseParams = "Noise_NNpsk0_25519_ChaChaPoly_BLAKE2s".parse().unwrap();
        let psk = [9u8; 32];
        let mut i = snow::Builder::new(params.clone())
            .psk(0, &psk)
            .unwrap()
            .build_initiator()
            .unwrap();
        let mut r = snow::Builder::new(params)
            .psk(0, &psk)
            .unwrap()
            .build_responder()
            .unwrap();
        let (mut m, mut p) = ([0u8; 256], [0u8; 256]);
        let n = i.write_message(&[], &mut m).unwrap();
        r.read_message(&m[..n], &mut p).unwrap();
        let n = r.write_message(&[], &mut m).unwrap();
        i.read_message(&m[..n], &mut p).unwrap();
        let (send, recv) = i.dangerously_get_raw_split();
        (
            Key::new(&send),
            Key::new(&recv),
            r.into_stateless_transport_mode().unwrap(),
        )
    }

    /// Byte for byte snow's transport: both ways, sizes around the block lengths, header and
    /// body split anywhere, after rekeying in both directions too.
    #[test]
    fn same_frames_as_snow() {
        let (mut send, mut recv, mut peer) = session();
        let mut n = 0;
        for _ in 0..3 {
            for size in [2, 3, 17, 63, 64, 65, 255, 256, 1024, 16 * 1024, 65_000] {
                let plain: Vec<u8> = (0..size).map(|i| u8::try_from(i % 251).unwrap()).collect();
                for cut in [0, 1, 2, size / 2, size] {
                    let mut ours = Vec::new();
                    send.seal(n, &plain[..cut], &plain[cut..], &mut ours);
                    let mut theirs = vec![0; size + TAG];
                    assert_eq!(
                        peer.write_message(n, &plain, &mut theirs).unwrap(),
                        size + TAG
                    );
                    // the peer's receiving key is our sending key, so the frames differ by
                    // direction: each side must read the other's
                    let mut back = vec![0; size + TAG];
                    let got = peer.read_message(n, &ours, &mut back).unwrap();
                    assert_eq!(&back[..got], &plain[..], "size {size} cut {cut}");
                    let mut out = vec![0; size];
                    recv.open(n, &theirs, &mut out).unwrap();
                    assert_eq!(out, plain, "size {size} cut {cut}");
                    n += 1;
                }
            }
            send.rekey();
            peer.rekey_incoming();
            peer.rekey_outgoing();
            recv.rekey();
        }
    }

    #[test]
    fn tampering_fails() {
        let (send, _, _) = session();
        let (mut c, mut out) = (Vec::new(), vec![0; 100]);
        send.seal(5, &[1, 2], &[3; 98], &mut c);
        assert!(send.open(6, &c, &mut out).is_err(), "other nonce");
        assert!(send.open(5, &c, &mut out[..99]).is_err(), "short output");
        assert!(send.open(5, &c[..TAG - 1], &mut []).is_err(), "short frame");
        let mut flipped = c.clone();
        flipped[3] ^= 1;
        assert!(send.open(5, &flipped, &mut out).is_err(), "flipped bit");
        send.open(5, &c, &mut out).unwrap();
        assert_eq!(&out[..2], &[1, 2]);
    }
}
