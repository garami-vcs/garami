//! Portable semantic hashing for native objects.
//!
//! This module follows Jujutsu's stable `ContentHash` convention. Sequence lengths are encoded as
//! little-endian `u64` values, enum discriminants as little-endian `u32` values, and integer
//! values in their little-endian representation. The final digest is BLAKE2b-512.

use std::collections::BTreeMap;

use blake2::digest::Update;
use blake2::{Blake2b512, Digest};

/// A value with a stable, portable semantic hash representation.
pub trait ContentHash {
    /// Adds this value's semantic representation to `state`.
    fn hash(&self, state: &mut impl Update);
}

/// Computes the 512-bit `BLAKE2b` semantic digest for `value`.
#[must_use]
pub fn blake2b_hash(value: &(impl ContentHash + ?Sized)) -> [u8; 64] {
    let mut hasher = Blake2b512::new();
    value.hash(&mut hasher);
    hasher.finalize().into()
}

/// Computes the 512-bit `BLAKE2b` digest of unframed bytes.
///
/// Jujutsu uses this form for file and symlink payloads so they can be hashed in one streaming
/// pass. Structured objects use [`blake2b_hash`] instead.
#[must_use]
pub fn raw_blake2b_hash(bytes: impl AsRef<[u8]>) -> [u8; 64] {
    let mut hasher = Blake2b512::new();
    Digest::update(&mut hasher, bytes.as_ref());
    hasher.finalize().into()
}

impl ContentHash for () {
    fn hash(&self, _state: &mut impl Update) {}
}

impl ContentHash for bool {
    fn hash(&self, state: &mut impl Update) {
        u8::from(*self).hash(state);
    }
}

impl ContentHash for u8 {
    fn hash(&self, state: &mut impl Update) {
        state.update(&[*self]);
    }
}

impl ContentHash for u32 {
    fn hash(&self, state: &mut impl Update) {
        state.update(&self.to_le_bytes());
    }
}

impl ContentHash for i32 {
    fn hash(&self, state: &mut impl Update) {
        state.update(&self.to_le_bytes());
    }
}

impl ContentHash for u64 {
    fn hash(&self, state: &mut impl Update) {
        state.update(&self.to_le_bytes());
    }
}

impl ContentHash for i64 {
    fn hash(&self, state: &mut impl Update) {
        state.update(&self.to_le_bytes());
    }
}

impl<T: ContentHash> ContentHash for [T] {
    fn hash(&self, state: &mut impl Update) {
        state.update(&(self.len() as u64).to_le_bytes());
        for value in self {
            value.hash(state);
        }
    }
}

impl<T: ContentHash> ContentHash for Vec<T> {
    fn hash(&self, state: &mut impl Update) {
        self.as_slice().hash(state);
    }
}

impl ContentHash for str {
    fn hash(&self, state: &mut impl Update) {
        self.as_bytes().hash(state);
    }
}

impl ContentHash for String {
    fn hash(&self, state: &mut impl Update) {
        self.as_str().hash(state);
    }
}

impl<T: ContentHash> ContentHash for Option<T> {
    fn hash(&self, state: &mut impl Update) {
        match self {
            None => state.update(&0_u32.to_le_bytes()),
            Some(value) => {
                state.update(&1_u32.to_le_bytes());
                value.hash(state);
            }
        }
    }
}

impl<K: ContentHash, V: ContentHash> ContentHash for BTreeMap<K, V> {
    fn hash(&self, state: &mut impl Update) {
        state.update(&(self.len() as u64).to_le_bytes());
        for (key, value) in self {
            key.hash(state);
            value.hash(state);
        }
    }
}

impl<A: ContentHash, B: ContentHash> ContentHash for (A, B) {
    fn hash(&self, state: &mut impl Update) {
        self.0.hash(state);
        self.1.hash(state);
    }
}

#[cfg(test)]
mod tests {
    use super::{ContentHash, blake2b_hash, raw_blake2b_hash};

    #[derive(Debug)]
    struct Fixture {
        values: Vec<Option<i32>>,
        number: i64,
    }

    impl ContentHash for Fixture {
        fn hash(&self, state: &mut impl blake2::digest::Update) {
            self.values.hash(state);
            self.number.hash(state);
        }
    }

    #[test]
    fn semantic_hash_matches_jujutsu_golden_fixture() {
        let fixture = Fixture {
            values: vec![None, Some(42)],
            number: 17,
        };

        assert_eq!(
            hex::encode(blake2b_hash(&fixture)),
            "e33c423b4b774b1353c414e0f9ef108822fde2fd5113fcd53bf7bd9e74e3206690b96af96373f268ed95dd020c7cbe171c7b7a6947fcaf5703ff6c8e208cefd4"
        );
    }

    #[test]
    fn sequence_boundaries_affect_the_hash() {
        assert_ne!(
            blake2b_hash(b"ab".as_slice()),
            blake2b_hash(b"a\0b".as_slice())
        );
    }

    #[test]
    fn raw_payload_hash_matches_jujutsu_and_differs_from_content_hash() {
        let raw = raw_blake2b_hash(b"abc");

        assert_eq!(
            hex::encode(raw),
            "ba80a53f981c4d0d6a2797b69f12f6e94c212f14685ac4b74b12bb6fdbffa2d17d87c5392aab792dc252d5de4533cc9518d38aa8dbf1925ab92386edd4009923"
        );
        assert_ne!(raw, blake2b_hash(b"abc".as_slice()));
    }
}
