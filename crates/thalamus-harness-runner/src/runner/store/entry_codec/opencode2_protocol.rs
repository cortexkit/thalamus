use rand::RngCore;
use std::sync::Mutex;

pub const SURFACE: &str = "/oc2/surface";
pub const PRE_USER: &str = "/oc2/pre_user";

/// A message id in OpenCode 2's own form (`msg_` and its ascending id): six bytes of
/// time and counter as hex, then fourteen random base-62 characters.
pub fn message_id() -> String {
    static LAST: Mutex<IdState> = Mutex::new(IdState {
        last_timestamp: 0,
        last_time: 0,
        counter: 0,
    });
    let mut last = LAST.lock().unwrap_or_else(|p| p.into_inner());
    message_id_at(&mut last, crate::now().0)
}

#[derive(Default)]
struct IdState {
    last_timestamp: u64,
    // The millisecond written into the id can be ahead of the caller's clock after an overflow.
    last_time: u64,
    counter: u64,
}

fn message_id_at(state: &mut IdState, now: u64) -> String {
    // OpenCode 2.6.7 keeps the counter inside its twelve bits: after 4,095 ids in one
    // millisecond, advance the id's millisecond instead of carrying into its timestamp.
    // That keeps later ids ahead of every id already issued for that millisecond.
    if now < state.last_timestamp || now > state.last_time {
        state.last_time = now;
        state.counter = 0;
    }
    state.last_timestamp = now;
    if state.counter == 0xfff {
        state.last_time = state.last_time.wrapping_add(1);
        state.counter = 0;
    }
    state.counter += 1;
    let value = state
        .last_time
        .wrapping_mul(0x1000)
        .wrapping_add(state.counter);
    let time: String = (0..6)
        .map(|index| format!("{:02x}", (value >> (40 - 8 * index)) & 0xff))
        .collect();
    const CHARS: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut bytes = [0u8; 14];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    let random: String = bytes
        .iter()
        .map(|byte| CHARS[usize::from(*byte) % 62] as char)
        .collect();
    format!("msg_{time}{random}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn time(id: &str) -> &str {
        &id[4..16]
    }

    fn expected_time(value: u64) -> String {
        format!("{:012x}", value & 0xffff_ffff_ffff)
    }

    #[test]
    fn message_ids_keep_their_order_when_a_millisecond_overflows() {
        let now = 1_700_000_000_000;
        let mut state = IdState::default();
        let ids: Vec<String> = (0..4100).map(|_| message_id_at(&mut state, now)).collect();
        assert_eq!(time(&ids[0]), expected_time(now * 0x1000 + 1));
        assert_eq!(time(&ids[4094]), expected_time(now * 0x1000 + 0xfff));
        assert_eq!(time(&ids[4095]), expected_time((now + 1) * 0x1000 + 1));

        let next = message_id_at(&mut state, now + 1);
        let times: Vec<&str> = ids.iter().map(|id| time(id)).collect();
        assert!(times.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(times.iter().all(|previous| *previous < time(&next)));
        assert_eq!(times.iter().collect::<BTreeSet<_>>().len(), times.len());
    }
}
