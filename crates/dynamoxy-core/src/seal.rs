//! Authenticated encryption of small tokens (sealed cursors).
//!
//! A sealed token is `version (1 byte) || nonce (12 bytes) || ciphertext || tag (16 bytes)`,
//! encrypted with AES-256-GCM-SIV under a 32-byte key and bound to associated data that is not
//! stored in it (what the token may be used for). GCM-SIV keeps the key safe when random nonces
//! repeat: a repeated nonce reveals only that two tokens hold the same plaintext for the same
//! associated data. Python derives the keys and builds the associated data
//! (`python/dynamoxy/query.py`, ADR 0031).

use aws_lc_rs::aead::{AES_256_GCM_SIV, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};

/// The format version, the first byte of every sealed token.
pub const VERSION: u8 = 1;

/// The length of a key.
pub const KEY_LEN: usize = 32;

/// The length of the authentication tag.
const TAG_LEN: usize = 16;

/// Bytes a sealed token adds to its plaintext.
pub const OVERHEAD: usize = 1 + NONCE_LEN + TAG_LEN;

fn key(key: &[u8; KEY_LEN]) -> LessSafeKey {
    // A 32-byte key is always valid for AES-256-GCM-SIV.
    LessSafeKey::new(UnboundKey::new(&AES_256_GCM_SIV, key).expect("a 32-byte key"))
}

/// Encrypts and authenticates `plaintext`, bound to `aad`, with a random nonce.
///
/// # Panics
///
/// When the operating system has no random numbers to give.
#[must_use]
pub fn seal(key_bytes: &[u8; KEY_LEN], aad: &[u8], plaintext: &[u8]) -> Vec<u8> {
    let mut nonce = [0u8; NONCE_LEN];
    aws_lc_rs::rand::fill(&mut nonce).expect("random numbers for a nonce");
    let mut sealed = Vec::with_capacity(plaintext.len() + OVERHEAD);
    sealed.push(VERSION);
    sealed.extend_from_slice(&nonce);
    let mut in_out = plaintext.to_vec();
    key(key_bytes)
        .seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(aad), &mut in_out)
        .expect("a plaintext under AES-GCM-SIV's limit");
    sealed.extend_from_slice(&in_out);
    sealed
}

/// The plaintext of a token [`seal`] made with `key_bytes` and `aad`, or `None` when it is not
/// one: another key, other associated data, another version, or changed or cut bytes.
#[must_use]
pub fn open(key_bytes: &[u8; KEY_LEN], aad: &[u8], sealed: &[u8]) -> Option<Vec<u8>> {
    if sealed.len() < OVERHEAD || sealed[0] != VERSION {
        return None;
    }
    let nonce = Nonce::try_assume_unique_for_key(&sealed[1..=NONCE_LEN]).ok()?;
    let mut in_out = sealed[1 + NONCE_LEN..].to_vec();
    let plaintext = key(key_bytes).open_in_place(nonce, Aad::from(aad), &mut in_out).ok()?;
    Some(plaintext.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: [u8; KEY_LEN] = [7; KEY_LEN];

    #[test]
    fn opens_what_it_sealed() {
        let sealed = seal(&KEY, b"table", b"{\"pk\":{\"S\":\"a\"}}");
        assert_eq!(sealed.len(), 16 + OVERHEAD);
        assert_eq!(sealed[0], VERSION);
        assert_eq!(open(&KEY, b"table", &sealed).as_deref(), Some(&b"{\"pk\":{\"S\":\"a\"}}"[..]));
    }

    #[test]
    fn hides_the_plaintext_and_uses_fresh_nonces() {
        let first = seal(&KEY, b"", b"ada@example.com");
        let second = seal(&KEY, b"", b"ada@example.com");
        assert_ne!(first, second);
        assert!(!first.windows(3).any(|window| window == b"ada"));
    }

    #[test]
    fn refuses_other_keys_data_and_changed_bytes() {
        let sealed = seal(&KEY, b"table", b"key");
        assert_eq!(open(&[8; KEY_LEN], b"table", &sealed), None);
        assert_eq!(open(&KEY, b"other", &sealed), None);
        for index in 0..sealed.len() {
            let mut changed = sealed.clone();
            changed[index] ^= 1;
            assert_eq!(open(&KEY, b"table", &changed), None, "byte {index}");
        }
        assert_eq!(open(&KEY, b"table", &sealed[..sealed.len() - 1]), None);
        assert_eq!(open(&KEY, b"table", &[]), None);
        assert_eq!(open(&KEY, b"table", &[VERSION; OVERHEAD - 1]), None);
    }

    #[test]
    fn seals_an_empty_plaintext() {
        let sealed = seal(&KEY, b"a", b"");
        assert_eq!(sealed.len(), OVERHEAD);
        assert_eq!(open(&KEY, b"a", &sealed), Some(Vec::new()));
    }
}
