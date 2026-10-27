//! Persistable SHA-256 state, using RustCrypto's public compression primitive.
//! Only complete blocks enter the core; an incomplete tail is restored as data,
//! not re-read from a discarded stream prefix.
use serde::{Deserialize, Serialize};

const IV: [u32; 8] = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
];

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct State {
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

    /// Rebuild the hash state of a stream prefix [0, floor) from Engram's
    /// `midstate` on a cut-bound `session.read`: `chaining` is SHA-256's eight
    /// state words (hex, big-endian) after every complete 64-byte block of the
    /// prefix, and `tail` (hex) is the `floor mod 64` bytes after them. Feeding
    /// the bytes from `floor` onward then finishes the whole-stream digest, so a
    /// reader holding only the bytes above a trimmed floor can still check it.
    pub(crate) fn from_midstate(
        chaining: &str,
        tail: &str,
        floor: u64,
    ) -> Result<Self, crate::Error> {
        let hex = |text: &str| -> Result<Vec<u8>, crate::Error> {
            if !text.len().is_multiple_of(2) {
                return Err("stream_digest_midstate_invalid".into());
            }
            (0..text.len())
                .step_by(2)
                .map(|i| {
                    u8::from_str_radix(&text[i..i + 2], 16)
                        .map_err(|_| "stream_digest_midstate_invalid".into())
                })
                .collect()
        };
        let words = hex(chaining)?;
        let tail = hex(tail)?;
        if words.len() != 32 || tail.len() >= 64 || tail.len() as u64 != floor % 64 {
            return Err("stream_digest_midstate_invalid".into());
        }
        let mut h = [0u32; 8];
        for (word, bytes) in h.iter_mut().zip(words.as_chunks::<4>().0) {
            *word = u32::from_be_bytes(*bytes);
        }
        Ok(Self {
            version: 1,
            h,
            hashed_len: floor - tail.len() as u64,
            tail,
        })
    }

    /// The `midstate` encoding of this state, as Engram sends it: the chaining
    /// words and the incomplete tail, both hex. Tests use it to play Engram.
    #[cfg(test)]
    pub(crate) fn midstate(&self) -> (String, String) {
        let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        let words: Vec<u8> = self.h.iter().flat_map(|w| w.to_be_bytes()).collect();
        (hex(&words), hex(&self.tail))
    }

    pub(crate) fn save(&self) -> Result<String, crate::Error> {
        Ok(serde_json::to_string(self)?)
    }

    pub(crate) fn len(&self) -> u64 {
        self.hashed_len + self.tail.len() as u64
    }

    fn block(&mut self, bytes: &[u8]) {
        let block = sha2::digest::generic_array::GenericArray::clone_from_slice(bytes);
        sha2::compress256(&mut self.h, std::slice::from_ref(&block));
        self.hashed_len = self.hashed_len.wrapping_add(64);
    }

    pub(crate) fn update(&mut self, mut bytes: &[u8]) {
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

    pub(crate) fn hex(&self) -> String {
        self.finalize().iter().map(|b| format!("{b:02x}")).collect()
    }
}

pub(crate) struct Writer<W> {
    inner: W,
    state: State,
}
impl<W: std::io::Write> Writer<W> {
    pub(crate) fn new(inner: W) -> Self {
        Self {
            inner,
            state: State::default(),
        }
    }
    pub(crate) fn finish(self) -> (W, State) {
        (self.inner, self.state)
    }
}
impl<W: std::io::Write> std::io::Write for Writer<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(bytes)?;
        self.state.update(&bytes[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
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
    fn midstate_from_any_floor_finishes_the_whole_stream_digest() {
        let mut rng = rand::rngs::StdRng::seed_from_u64(0x6d696473);
        let mut input = vec![0; 5 * 64 + 17];
        rng.fill_bytes(&mut input);
        let expected: [u8; 32] = Sha256::digest(&input).into();
        // Floors on and off a 64-byte block boundary, including zero, where
        // Engram sends the fresh state.
        for floor in [0, 1, 63, 64, 65, 128, 200, 320, input.len()] {
            let mut prefix = State::default();
            prefix.update(&input[..floor]);
            let (chaining, tail) = prefix.midstate();
            let mut state = State::from_midstate(&chaining, &tail, floor as u64).unwrap();
            assert_eq!(state.len(), floor as u64);
            state.update(&input[floor..]);
            assert_eq!(state.finalize(), expected, "floor={floor}");
        }
        let (chaining, tail) = State::default().midstate();
        assert!(State::from_midstate(&chaining, &tail, 1).is_err());
        assert!(State::from_midstate(&chaining[2..], &tail, 0).is_err());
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
