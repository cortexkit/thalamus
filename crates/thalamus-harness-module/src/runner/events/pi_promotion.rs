//! Pi sends the runner promoted to start a run of their own instead of joining a running
//! turn: which sends they are, deferring the reservation of one that can't be settled yet,
//! and a debug line when an observation that held one is discarded.
use super::*;

pub(super) fn is_pi_promoted_steer(session: &SessionRecord, send: &SendRecord) -> bool {
    session.harness == crate::runner::host::PI
        && send.delivery == "steer"
        && send.ordered.as_ref().is_some_and(|order| order.promoted)
}

pub(super) fn defer_pi_promotion(
    session_ref: &str,
    send: &mut SendRecord,
    now: u64,
    reason: &str,
) -> bool {
    if send.reconcile_deadline_ms.is_some() {
        return false;
    }
    let deadline = now.saturating_add(DELIVERY_RECONCILE_WAIT_MS);
    send.reconcile_deadline_ms = Some(deadline);
    tracing::debug!(target: "runner", session = session_ref, send = %send.send_id, run = %send.run_id,
        reason, deadline, "deferring a Pi promotion reservation");
    true
}

pub(super) fn pending_pi_promotions(
    session: &SessionRecord,
    sends: &[SendRecord],
) -> Vec<(String, String)> {
    if session.harness != crate::runner::host::PI
        || !tracing::enabled!(target: "runner", tracing::Level::DEBUG)
    {
        return Vec::new();
    }
    sends
        .iter()
        .filter(|send| {
            send.state == SendState::Accepted
                && send.delivered.as_ref().is_none_or(|d| d.r#as == "pending")
                && send.ordered.as_ref().is_some_and(|order| {
                    order.promoted && (send.delivery == "steer" || order.pi_resume.is_some())
                })
        })
        .map(|send| (send.send_id.clone(), send.run_id.clone()))
        .collect()
}

pub(super) fn log_discarded_pi_promotions(
    session_ref: &str,
    phase: &str,
    promotions: &[(String, String)],
) {
    for (send, run) in promotions {
        tracing::debug!(target: "runner", session = session_ref, send = %send, run = %run, phase,
            "a discarded observation held a pending Pi promotion");
    }
}
