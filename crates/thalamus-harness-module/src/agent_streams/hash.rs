//! SHA-256 running state over a stream, kept with the cursor so the producer can tell
//! Engram's digest at any recorded end from its own, and converted to and from the
//! `midstate` encoding Engram's `session.digest` and cut-bound reads carry.
use super::door::{hex, unhex, Midstate};
pub(crate) use crate::stream_digest::State;
use serde_json::json;

/// The state saved with a cursor row.
pub(crate) fn save(state: &State) -> String {
    state.save().expect("a hash state always encodes")
}

pub(crate) fn load(text: &str) -> Result<State, crate::Error> {
    State::load(text)
}

/// The state after `[0, at)` from Engram's `midstate` for offset `at`: the eight chaining
/// words after every whole 64-byte block, and the `at mod 64` bytes after them.
pub(crate) fn from_midstate(midstate: &Midstate, at: u64) -> Result<State, crate::Error> {
    let words = unhex(&midstate.chaining).ok_or("agent_stream_midstate_invalid")?;
    let tail = unhex(&midstate.tail).ok_or("agent_stream_midstate_invalid")?;
    if words.len() != 32 || tail.len() >= 64 || tail.len() as u64 != at % 64 {
        return Err("agent_stream_midstate_invalid".into());
    }
    let h: Vec<u32> = words
        .chunks(4)
        .map(|word| u32::from_be_bytes(word.try_into().expect("four bytes")))
        .collect();
    // The saved form of `State` is its own fields, which the stream digest module reads
    // back and checks; building it here keeps that module the one owner of the format.
    State::load(
        &json!({"version": 1, "h": h, "hashed_len": at - tail.len() as u64, "tail": tail})
            .to_string(),
    )
}

/// Engram's `midstate` encoding of `state`. The stand-in door answers with it.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn midstate(state: &State) -> Midstate {
    let saved: serde_json::Value =
        serde_json::from_str(&save(state)).expect("a saved state is JSON");
    let words: Vec<u8> = saved["h"]
        .as_array()
        .expect("the state has its chaining words")
        .iter()
        .flat_map(|word| (word.as_u64().unwrap_or_default() as u32).to_be_bytes())
        .collect();
    let tail: Vec<u8> = saved["tail"]
        .as_array()
        .expect("the state has its tail")
        .iter()
        .map(|byte| byte.as_u64().unwrap_or_default() as u8)
        .collect();
    Midstate {
        chaining: hex(&words),
        tail: hex(&tail),
    }
}

/// SHA-256 of `bytes`, hex.
pub(crate) fn digest_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex(&Sha256::digest(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_midstate_round_trips_at_every_offset_around_a_block() {
        let bytes: Vec<u8> = (0..300u32).map(|n| (n * 7) as u8).collect();
        for at in [0usize, 1, 55, 63, 64, 65, 128, 200, 300] {
            let mut state = State::default();
            state.update(&bytes[..at]);
            let mut restored = from_midstate(&midstate(&state), at as u64).unwrap();
            assert_eq!(restored.len(), at as u64);
            restored.update(&bytes[at..]);
            assert_eq!(restored.hex(), digest_hex(&bytes), "at={at}");
        }
        assert!(from_midstate(&midstate(&State::default()), 1).is_err());
    }
}
