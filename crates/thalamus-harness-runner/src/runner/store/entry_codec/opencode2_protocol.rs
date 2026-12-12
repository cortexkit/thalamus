use std::sync::Mutex;

pub const SURFACE: &str = "/oc2/surface";
pub const PRE_USER: &str = "/oc2/pre_user";

/// A message id in OpenCode 2's own form (`msg_` and its ascending id): six bytes of
/// time and counter as hex, then fourteen random base-62 characters.
pub(crate) fn message_id() -> String {
    use rand::RngCore;
    static LAST: Mutex<(u64, u64)> = Mutex::new((0, 0));
    let now = crate::now().0;
    let counter = {
        let mut last = LAST.lock().unwrap_or_else(|p| p.into_inner());
        if last.0 != now {
            *last = (now, 0);
        }
        last.1 += 1;
        last.1
    };
    let value = now.wrapping_mul(0x1000).wrapping_add(counter);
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
