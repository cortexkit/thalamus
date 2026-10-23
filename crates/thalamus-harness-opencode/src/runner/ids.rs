//! New delivery IDs must sort after messages already present at handoff, even when creation
//! timestamps tie. Verified on real private OpenCode 1.18.35: the module's
//! `real_opencode_bridge_delivery_and_tied_history_order` test reads host HTTP history and
//! confirms a new notice follows all five existing messages with six equal timestamps.
//! Only the disposable host database is changed to force ties; the runner clock is frozen
//! at that timestamp before allocation so its observed-ID path also runs.
//!
//! IDs are `<prefix>_<12 hex digits><14 random base-62 characters>`. The hex digits
//! encode the low six bytes of `Unix milliseconds * 4096 + counter`, as in OpenCode 1.18.35:
//! https://github.com/anomalyco/opencode/blob/v1.18.35/packages/opencode/src/id/id.ts#L16-L70
//! OpenCode resets its counter whenever the clock changes, even backward. This adapter
//! instead retains a high-water mark so its own IDs cannot reorder after clock rollback.
//!
//! Runner inputs append `_thalamus_v1_s` (start) or `_thalamus_v1_j` (join) after
//! the complete 30-byte native message id. The original timestamp, counter and
//! all 14 random characters remain intact, so ordering between distinct native
//! bases is decided before the marker. Part ids remain unmarked. A `llmr:`
//! delivery's durable `:start`/`:join` suffix overrides its native delivery class;
//! other adapter deliveries start runs except steers and no-reply notices.
//! This is a local plugin/module convention, not authentication: another client
//! able to choose ids could forge it. Module-launched hosts are sealed from that.
use super::{
    DeliveryClass, DeliveryId, DeliveryOrigin, DeliveryRequest, HostDeliveryMetadata, MessageId,
    RunnerError, Timestamp, Value,
};
use rand::RngCore;
use std::sync::Mutex;

pub(super) const ENCODING: &str = "opencode-v1-ascending-monotonic-1";
const MASK: u64 = (1 << 48) - 1;
static PROCESS_IDS: Mutex<NativeIds> = Mutex::new(NativeIds { last: None });
const START: &str = "_thalamus_v1_s";
const JOIN: &str = "_thalamus_v1_j";

pub(super) fn run_start(id: &str) -> Option<bool> {
    let (base, start) = if let Some(base) = id.strip_suffix(START) {
        (base, true)
    } else {
        (id.strip_suffix(JOIN)?, false)
    };
    (base.starts_with("msg_") && stamp(base).is_some()).then_some(start)
}
fn starts_run(request: &DeliveryRequest) -> bool {
    if request.delivery_id.0.starts_with("llmr:") {
        if request.delivery_id.0.ends_with(":start") {
            return true;
        }
        if request.delivery_id.0.ends_with(":join") {
            return false;
        }
    }
    request.origin != DeliveryOrigin::SystemNotice && request.class != DeliveryClass::Steer
}

#[derive(Default)]
pub(super) struct NativeIds {
    last: Option<u64>,
}
impl NativeIds {
    fn next(&mut self, now: Timestamp, observed: Option<u64>) -> Result<u64, RunnerError> {
        let base = ((now.0 as u128 * 0x1000) & MASK as u128) as u64;
        let floor = self.last.into_iter().chain(observed).max();
        let stamp = base
            .saturating_add(1)
            .max(floor.map_or(0, |last| last.saturating_add(1)));
        if stamp > MASK {
            return Err(RunnerError::IdAllocationExhausted);
        }
        self.last = Some(stamp);
        Ok(stamp)
    }
    pub(super) fn allocate(
        &mut self,
        _id: &DeliveryId,
        now: Timestamp,
        observed: Option<u64>,
        start: bool,
    ) -> Result<HostDeliveryMetadata, RunnerError> {
        let message = self.next(now, observed)?;
        let part = self.next(now, None)?;
        Ok(HostDeliveryMetadata {
            encoding: ENCODING.into(),
            message_id: MessageId(format!(
                "{}{}",
                render("msg", message),
                if start { START } else { JOIN }
            )),
            part_id: render("prt", part),
        })
    }
}
pub(super) fn allocate(
    request: &DeliveryRequest,
    now: Timestamp,
    history: &[Value],
) -> Result<HostDeliveryMetadata, RunnerError> {
    // Separate host/module counters can differ within one millisecond. Advance past native
    // IDs already observed at that timestamp so the new user row cannot sort before them.
    let observed = history
        .iter()
        .filter(|row| row["info"]["time"]["created"].as_u64() == Some(now.0))
        .flat_map(|row| {
            std::iter::once(&row["info"]["id"]).chain(
                row["parts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|part| &part["id"]),
            )
        })
        .filter_map(|id| id.as_str().and_then(stamp))
        .max();
    PROCESS_IDS
        .lock()
        .map_err(|_| RunnerError::IdAllocationExhausted)?
        .allocate(&request.delivery_id, now, observed, starts_run(request))
}
fn stamp(id: &str) -> Option<u64> {
    let id = id
        .strip_suffix(START)
        .or_else(|| id.strip_suffix(JOIN))
        .unwrap_or(id);
    let tail = id
        .strip_prefix("msg_")
        .or_else(|| id.strip_prefix("prt_"))?;
    if tail.len() != 26
        || !tail.is_ascii()
        || !tail.as_bytes()[12..].iter().all(u8::is_ascii_alphanumeric)
    {
        return None;
    }
    u64::from_str_radix(&tail[..12], 16).ok()
}
fn render(prefix: &str, stamp: u64) -> String {
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut entropy = [0u8; 14];
    rand::thread_rng().fill_bytes(&mut entropy);
    let suffix: String = entropy
        .into_iter()
        .map(|byte| ALPHABET[(byte % 62) as usize] as char)
        .collect();
    format!("{prefix}_{stamp:012x}{suffix}")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn run_markers_do_not_change_order_between_distinct_native_bases() {
        let bases = [
            "msg_000000064001aaaaaaaaaaaaaa",
            "msg_000000064001AAAAAAAAAAAAAA",
            "msg_00000006400200000000000000",
            "msg_000000064000zzzzzzzzzzzzzz",
        ];
        for base in bases {
            for other in bases {
                if base != other {
                    for suffix in [START, JOIN] {
                        let marked = format!("{base}{suffix}");
                        assert_eq!(marked.as_str().cmp(other), base.cmp(other));
                        assert_eq!(stamp(&marked), stamp(base));
                    }
                }
            }
        }
    }
    #[test]
    fn native_layout_and_monotonic_counter_survive_repeated_and_backwards_clock() {
        let mut ids = NativeIds::default();
        let a = ids
            .allocate(&DeliveryId("a".into()), Timestamp(100), None, true)
            .unwrap();
        let b = ids
            .allocate(&DeliveryId("b".into()), Timestamp(100), None, true)
            .unwrap();
        let c = ids
            .allocate(&DeliveryId("c".into()), Timestamp(90), None, false)
            .unwrap();
        assert!(a.message_id.0 < b.message_id.0 && b.message_id.0 < c.message_id.0);
        assert_eq!(stamp(&a.message_id.0), Some(0x64001));
        assert_eq!(stamp(&a.part_id), Some(0x64002));
        assert_eq!(stamp(&b.message_id.0), Some(0x64003));
        assert_eq!(stamp(&c.message_id.0), Some(0x64005));
        assert_eq!(a.message_id.0.len(), 44);
        assert_eq!(run_start(&a.message_id.0), Some(true));
        assert_eq!(run_start(&c.message_id.0), Some(false));
        assert_eq!(a.part_id.len(), 30);
    }
    #[test]
    fn exhaustion_refuses_instead_of_wrapping_a_monotonic_id() {
        let mut ids = NativeIds { last: Some(MASK) };
        assert!(matches!(
            ids.allocate(&DeliveryId("full".into()), Timestamp(0), None, true),
            Err(RunnerError::IdAllocationExhausted)
        ));
    }
}
