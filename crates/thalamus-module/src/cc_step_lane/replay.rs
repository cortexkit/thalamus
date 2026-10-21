//! Notice control for private replay builds; production never compiles this module.
use super::{LaneInner, StepLane};
use serde_json::{json, Value};

#[derive(Default)]
pub(super) struct NoticeGate {
    held: bool,
    skipped: u64,
}

pub(super) fn hold_notice(lane: &LaneInner, reference: &str) -> bool {
    let mut gates = lane.replay_notices.lock().unwrap();
    let Some(gate) = gates.get_mut(reference).filter(|gate| gate.held) else {
        return false;
    };
    gate.skipped += 1;
    true
}

impl StepLane {
    pub(crate) async fn replay_advance_notices(
        &self,
        reference: &str,
        action: &str,
    ) -> Result<Value, crate::ManagementError> {
        if !matches!(action, "hold" | "release" | "status") {
            return Err(crate::ManagementError {
                code: "invalid_request",
                message: "action must be hold, release or status".into(),
            });
        }
        let runtime = self
            .inner
            .stored_runtime(reference)
            .map_err(|message| crate::ManagementError {
                code: "store_unavailable",
                message,
            })?
            .ok_or_else(|| crate::ManagementError {
                code: "session_unknown",
                message: "no async session owns this reference".into(),
            })?;
        // Synchronize with the publisher, not the turn or session reader. Once
        // hold answers, no publish for this session is in flight. Notices remain
        // in the durable outbox, and session.read can still serve the new tags.
        let _bus = runtime.bus_gate.lock().await;
        let mut gates = self.inner.replay_notices.lock().unwrap();
        let gate = gates.entry(reference.into()).or_default();
        match action {
            "hold" => gate.held = true,
            "release" => gate.held = false,
            _ => {}
        }
        let reply = json!({"held": gate.held, "skipped": gate.skipped});
        if action == "release" {
            self.inner.notice_wake.notify_one();
        }
        Ok(reply)
    }
}
