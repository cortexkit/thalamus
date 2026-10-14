//! OpenCode 2 message IDs only need the `^msg_` prefix (the 2.0.26 OpenAPI schema), and
//! history follows admission order rather than ID order, so these IDs carry no ordering
//! duty. They keep the 1.x layout, `msg_<12 hex digits><14 random base-62 characters>`,
//! where the hex digits are the low six bytes of `Unix milliseconds * 4096 + counter`, with a
//! process high-water mark so IDs from this process never repeat. 2.x has no message parts,
//! so no part ID is allocated.
use super::{HostDeliveryMetadata, MessageId, RunnerError, Timestamp};
use rand::RngCore;
use std::sync::Mutex;

pub(super) const ENCODING: &str = "opencode-v2-msg-1";
const MASK: u64 = (1 << 48) - 1;
static LAST: Mutex<Option<u64>> = Mutex::new(None);

fn next(last: &mut Option<u64>, now: Timestamp) -> Result<u64, RunnerError> {
    let base = ((now.0 as u128 * 0x1000) & MASK as u128) as u64;
    let stamp = base
        .saturating_add(1)
        .max(last.map_or(0, |last| last.saturating_add(1)));
    if stamp > MASK {
        return Err(RunnerError::IdAllocationExhausted);
    }
    *last = Some(stamp);
    Ok(stamp)
}
pub(super) fn allocate(now: Timestamp) -> Result<HostDeliveryMetadata, RunnerError> {
    let stamp = next(
        &mut *LAST
            .lock()
            .map_err(|_| RunnerError::IdAllocationExhausted)?,
        now,
    )?;
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut entropy = [0u8; 14];
    rand::thread_rng().fill_bytes(&mut entropy);
    let suffix: String = entropy
        .into_iter()
        .map(|byte| ALPHABET[(byte % 62) as usize] as char)
        .collect();
    Ok(HostDeliveryMetadata {
        encoding: ENCODING.into(),
        message_id: MessageId(format!("msg_{stamp:012x}{suffix}")),
        part_id: String::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ids_are_unique_message_ids_without_parts_even_when_the_clock_repeats() {
        let a = allocate(Timestamp(100)).unwrap();
        let b = allocate(Timestamp(100)).unwrap();
        let c = allocate(Timestamp(90)).unwrap();
        for ids in [&a, &b, &c] {
            assert!(ids.message_id.0.starts_with("msg_"));
            assert_eq!(ids.message_id.0.len(), 30);
            assert!(ids.part_id.is_empty());
            assert_eq!(ids.encoding, ENCODING);
        }
        assert!(a.message_id.0 < b.message_id.0 && b.message_id.0 < c.message_id.0);
    }
    #[test]
    fn exhaustion_refuses_instead_of_wrapping() {
        assert!(matches!(
            next(&mut Some(MASK), Timestamp(0)),
            Err(RunnerError::IdAllocationExhausted)
        ));
    }
}
