//! Persistable SHA-256 state, using RustCrypto's public compression primitive.
//! Only complete blocks enter the core; an incomplete tail is restored as data,
//! not re-read from a discarded stream prefix.
use serde::{Deserialize, Serialize};

const IV: [u32; 8] = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
];

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct State {
    version: u32,
    h: [u32; 8],
    hashed_len: u64,
    tail: Vec<u8>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            version: 1,
            h: IV,
            hashed_len: 0,
            tail: Vec::new(),
        }
    }
}

impl State {
    pub(crate) fn load(encoded: &str) -> Result<Self, crate::Error> {
        let state: Self = serde_json::from_str(encoded)?;
        if state.version != 1 {
            return Err("stream_digest_unknown_version".into());
        }
        if state.tail.len() >= 64 {
            return Err("stream_digest_invalid_tail".into());
        }
        if !state.hashed_len.is_multiple_of(64)
            || state
                .hashed_len
                .checked_add(state.tail.len() as u64)
                .is_none()
        {
            return Err("stream_digest_invalid_length".into());
        }
        Ok(state)
    }

    pub(crate) fn save(&self) -> Result<String, crate::Error> {
        Ok(serde_json::to_string(self)?)
    }

    // The harness module's tests read the length; an empty digest state is never asked about.
    #[allow(clippy::len_without_is_empty)]
    pub fn len(&self) -> u64 {
        self.hashed_len + self.tail.len() as u64
    }

    fn block(&mut self, bytes: &[u8]) {
        let block = sha2::digest::generic_array::GenericArray::clone_from_slice(bytes);
        sha2::compress256(&mut self.h, std::slice::from_ref(&block));
        self.hashed_len = self.hashed_len.wrapping_add(64);
    }

    pub fn update(&mut self, mut bytes: &[u8]) {
        if !self.tail.is_empty() {
            let count = (64 - self.tail.len()).min(bytes.len());
            self.tail.extend_from_slice(&bytes[..count]);
            bytes = &bytes[count..];
            if self.tail.len() == 64 {
                let block = std::mem::take(&mut self.tail);
                self.block(&block);
            }
        }
        while bytes.len() >= 64 {
            self.block(&bytes[..64]);
            bytes = &bytes[64..];
        }
        self.tail.extend_from_slice(bytes);
    }

    pub(crate) fn finalize(&self) -> [u8; 32] {
        let bit_len = self.len().wrapping_mul(8);
        let mut state = self.clone();
        let mut padding = [0u8; 128];
        padding[0] = 0x80;
        let padding_len = if self.tail.len() < 56 {
            56 - self.tail.len()
        } else {
            120 - self.tail.len()
        };
        state.update(&padding[..padding_len]);
        state.update(&bit_len.to_be_bytes());
        debug_assert!(state.tail.is_empty());
        let mut output = [0; 32];
        for (word, bytes) in state.h.iter().zip(output.as_chunks_mut::<4>().0) {
            bytes.copy_from_slice(&word.to_be_bytes());
        }
        output
    }

    pub fn hex(&self) -> String {
        self.finalize().iter().map(|b| format!("{b:02x}")).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{RngCore, SeedableRng};
    use sha2::{Digest, Sha256};

    #[test]
    fn persisted_sha256_matches_rustcrypto_at_every_short_split() {
        let mut rng = rand::rngs::StdRng::seed_from_u64(0x5a256);
        for length in 0..=300 {
            let mut input = vec![0; length];
            rng.fill_bytes(&mut input);
            let expected: [u8; 32] = Sha256::digest(&input).into();
            for split in 0..=length {
                let mut state = State::default();
                state.update(&input[..split]);
                let mut state = State::load(&state.save().unwrap()).unwrap();
                state.update(&input[split..]);
                assert_eq!(state.finalize(), expected, "length={length}, split={split}");
            }
        }
    }

    #[test]
    fn persisted_sha256_matches_rustcrypto_for_large_random_splits() {
        let mut rng = rand::rngs::StdRng::seed_from_u64(0x4d69647374617465);
        for length in [3 * 64 + 55, 3 * 64 + 56, 3 * 64 + 64, 2 * 1024 * 1024 + 65] {
            let mut input = vec![0; length];
            rng.fill_bytes(&mut input);
            let expected: [u8; 32] = Sha256::digest(&input).into();
            let mut splits = vec![
                0,
                1,
                55,
                56,
                63,
                64,
                65,
                length / 2,
                length - 65,
                length - 64,
                length - 1,
                length,
            ];
            // Retain block/padding edges and a large partial-block midstate without
            // rehashing the same multi-MiB input at dozens of redundant offsets.
            splits.sort_unstable();
            splits.dedup();
            for split in splits {
                let mut state = State::default();
                state.update(&input[..split]);
                let mut state = State::load(&state.save().unwrap()).unwrap();
                state.update(&input[split..]);
                assert_eq!(state.finalize(), expected, "length={length}, split={split}");
            }
        }
    }

    #[test]
    fn persisted_sha256_refuses_unknown_versions_and_invalid_tails() {
        let encoded = State::default().save().unwrap();
        let mut value: serde_json::Value = serde_json::from_str(&encoded).unwrap();
        value["version"] = 2.into();
        assert_eq!(
            State::load(&value.to_string()).err().unwrap().to_string(),
            "stream_digest_unknown_version"
        );
        value["version"] = 1.into();
        value["tail"] = serde_json::json!(vec![0; 64]);
        assert_eq!(
            State::load(&value.to_string()).err().unwrap().to_string(),
            "stream_digest_invalid_tail"
        );
    }
}
