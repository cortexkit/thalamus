//! Project a send's durable state to the receipt used by callers and notices.
use crate::runner::{
    answer_notes, causes, groups, restart, selected_turn, spend_wait, Baseline, RunRecord, Runner,
    SendRecord, SendState,
};
use cortexkit_role_llm_runner::send::{delivered_as, SendReply};
use serde_json::{json, Value};

/// Whether a `pending` reply in `session` names the send's `submission_id`: exactly when
/// its harness declares `retract`, the one use of the id (llm-runner §9). Later answers
/// report the delivery and its run, never the submission.
fn names_submission(harness: &str) -> bool {
    crate::runner::declares_group(harness, groups::RETRACT)
}

/// The stored send-status projection, shared by status reads and transactional notices.
/// Of the session it reads only its harness and baseline, so a notice can be built
/// without decoding the session's whole record.
pub(in crate::runner) fn project(
    harness: &str,
    baseline: &Baseline,
    send: &SendRecord,
    run: Option<&RunRecord>,
    handed: bool,
) -> Value {
    if matches!(send.state, SendState::Superseded | SendState::Expired) {
        return causes::send_outcome(
            send,
            run,
            harness,
            json!({"state": if send.state == SendState::Superseded {"superseded"} else {"expired"}}),
        );
    }
    // A send proved not to have landed and unable to land later: final, the same on
    // every read, with no `delivered` receipt. Its run id is
    // named only when that run was recorded: an ordered send that never started a turn
    // has a provisional id no `run.status` or `run.result` knows.
    if let Some(not_delivered) = &send.not_delivered {
        let mut reply = SendReply::new(cortexkit_role_llm_runner::send::states::NOT_DELIVERED)
            .with_reason(&not_delivered.reason);
        if run.is_some() {
            reply = reply.with_run_id(&send.run_id);
        }
        // The sender can match a never-delivered refusal to the pending submission.
        if (not_delivered.reason == cortexkit_role_llm_runner::send::REASON_CATALOG_WITHDRAWN
            || spend_wait::is_wait_error(&not_delivered.reason))
            && names_submission(harness)
        {
            reply = reply.with_submission_id(Runner::submission_id(send));
        }
        // Senders repeat a message that a limit kept back. This one would only put the cost
        // that the person refused in front of them again, so the answer says so.
        reply.detail = run.and_then(RunRecord::declined_cost).cloned();
        if send.first {
            reply = reply.with_baseline(baseline.clone());
        }
        return causes::send_outcome(
            send,
            run,
            harness,
            serde_json::to_value(reply).expect("send reply is JSON"),
        );
    }
    if let Some(run) = run.filter(|run| run.restart_wait().is_some()) {
        let mut reply = SendReply::new("paused")
            .with_pause_reason(restart::REASON)
            .with_run_id(&run.run_id);
        if let Some(delivered) = &send.delivered {
            reply = reply.with_delivered(delivered.clone());
        }
        if send.first {
            reply = reply.with_baseline(baseline.clone());
        }
        return serde_json::to_value(reply).expect("send reply is JSON");
    }
    // An ordered steer can be handed to the host while a tool is still running,
    // before the next step delivers it. Selection is not confirmation:
    // keep its submission pending until the receipt becomes final.
    let awaiting_ordered_steer = send.delivery == "steer"
        && send
            .delivered
            .as_ref()
            .is_none_or(|d| d.r#as == delivered_as::PENDING);
    if send.ordered.is_some()
        && ((selected_turn::waits_for_boundary(send)
            && send
                .delivered
                .as_ref()
                .is_none_or(|d| d.r#as == delivered_as::PENDING))
            || awaiting_ordered_steer
            || answer_notes::is_in_answer(send))
    {
        let mut reply = json!({"state": "pending"});
        if names_submission(harness) {
            reply["submission_id"] = json!(Runner::submission_id(send));
        }
        if send.first {
            reply["baseline"] = json!(baseline);
        }
        if let Some(wait) = &send.send_awaits {
            reply["send_awaits"] = json!(wait);
        }
        return reply;
    }
    let mut reply = match run {
        // A send that starts its own run has started once the host has it, even
        // before the landing is confirmed: `active` with its run, and `delivered`
        // absent until the receipt confirms delivery. Before hand-over, a send can name the
        // pending run committed with it without claiming that the host has it.
        Some(run) if run.state == "pending" && run.send_id == send.send_id && handed => {
            SendReply::new(cortexkit_role_llm_runner::send::states::ACTIVE).with_run_id(&run.run_id)
        }
        Some(run) if run.state == "pending" => {
            let reply = SendReply::new(cortexkit_role_llm_runner::send::states::PENDING)
                .with_run_id(&run.run_id);
            if names_submission(harness) {
                reply.with_submission_id(Runner::submission_id(send))
            } else {
                reply
            }
        }
        // A steer whose run ended before the host had it still goes out: it starts a run of
        // its own. Until then `finished` would read as delivered into the run that ended.
        Some(run)
            if run.terminal()
                && send.delivery == "steer"
                && run.send_id != send.send_id
                && send.delivered.is_none()
                && !handed =>
        {
            let reply = SendReply::new(cortexkit_role_llm_runner::send::states::PENDING);
            if names_submission(harness) {
                reply.with_submission_id(Runner::submission_id(send))
            } else {
                reply
            }
        }
        Some(run) if run.terminal() => {
            SendReply::new(cortexkit_role_llm_runner::send::states::FINISHED)
                .with_run_id(&run.run_id)
        }
        Some(run) => {
            SendReply::new(cortexkit_role_llm_runner::send::states::ACTIVE).with_run_id(&run.run_id)
        }
        None => SendReply::new(cortexkit_role_llm_runner::send::states::FINISHED),
    };
    if let Some(delivered) = &send.delivered {
        reply = reply.with_delivered(delivered.clone());
        if delivered.is_delivered() || delivered.r#as == delivered_as::UNKNOWN {
            // Use the run_id stored on the send even if retention removed the run
            // row or the run has not advanced past pending yet.
            reply = reply.with_run_id(&send.run_id);
        }
    }
    if send.first {
        reply = reply.with_baseline(baseline.clone());
    }
    if reply.state == cortexkit_role_llm_runner::send::states::PENDING {
        if let Some(wait) = &send.send_awaits {
            reply = reply.with_send_awaits((**wait).clone());
        }
    }
    causes::send_outcome(
        send,
        run,
        harness,
        serde_json::to_value(reply).expect("send reply is JSON"),
    )
}
