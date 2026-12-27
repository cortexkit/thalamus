//! How messages and turns end that never reached a host, or that the host took without asking
//! the model.

use super::*;

/// The run-error `cause` of a run whose prompt the runner proved never left the module on
/// either of its hand-overs: no adapter recorded it, so nothing was written toward the
/// host. One of the causes llm-runner names for `handover_failed` (an open string the
/// crate has no constant for).
pub(in crate::runner) const HANDOVER_NOTHING_WRITTEN: &str =
    thalamus_harness::ledger::not_forwarded_causes::NOTHING_WRITTEN;

/// End `send` as never delivered, for `reason`: its words provably never reached a host.
/// Its kept prompt is cleared and it reads `delivered: not_sent` beside the mark, so a
/// build without the mark answers it as before. Its run, if it hadn't started, ends
/// `error` of class `host_unavailable` for that reason, otherwise `handover_failed`,
/// with `cause`, having taken no model step. A send joining a run already in progress
/// never ends that shared run. The caller's write must also retire the send's delivery in the ledger
/// (`Tx::retire_unhanded`), or write none of this.
pub(in crate::runner) fn not_delivered(
    send: &mut SendRecord,
    runs: &mut [RunRecord],
    reason: &str,
    cause: Option<&str>,
    now: u64,
    events: &mut Vec<Value>,
    changed_runs: &mut BTreeSet<String>,
) {
    mark_not_delivered(send, reason);
    let Some(run) = runs.iter_mut().find(|run| starts(run, send)) else {
        return;
    };
    if run.cancel_requested {
        run.state = cortexkit_role_llm_runner::run::states::CANCELLED.to_owned();
        run.ended_at = Some(now);
        changed_runs.insert(run.run_id.clone());
        events.push(json!({"event": "run_ended", "run_id": run.run_id, "state": run.state}));
        return;
    }
    let class = if reason == cortexkit_role_llm_runner::send::REASON_HOST_UNAVAILABLE {
        cortexkit_role_llm_runner::errors::run_error_classes::HOST_UNAVAILABLE
    } else {
        cortexkit_role_llm_runner::errors::run_error_classes::HANDOVER_FAILED
    };
    let mut error = cortexkit_role_llm_runner::run::RunError::new(
        class,
        "the prompt was never handed to the host",
        cortexkit_role_llm_runner::errors::provider_codes::PROVIDER_ERROR,
    );
    if let Some(cause) = cause {
        error = error.with_cause(cause);
    }
    run.state = "error".into();
    run.reason = None;
    run.error = Some(serde_json::to_value(error).expect("run error is JSON"));
    run.ended_at = Some(now);
    changed_runs.insert(run.run_id.clone());
    events.push(json!({"event": "run_ended", "run_id": run.run_id, "state": run.state}));
}

/// Whether `run` is the one that `send` starts, and hasn't begun.
pub(super) fn starts(run: &RunRecord, send: &SendRecord) -> bool {
    run.run_id == send.run_id && run.send_id == send.send_id && run.state == "pending"
}

/// Whether a caller has stopped the turn that `send` starts. Its host provably never took the
/// message, so it isn't handed over a second time: it ends with [`not_delivered`].
pub(in crate::runner) fn stopped_before_start(send: &SendRecord, runs: &[RunRecord]) -> bool {
    runs.iter()
        .any(|run| starts(run, send) && run.cancel_requested)
}

pub(in crate::runner) fn mark_not_delivered(send: &mut SendRecord, reason: &str) {
    send.prompt = None;
    send.reconcile_deadline_ms = None;
    send.delivered = Some(Delivered::new("not_sent"));
    send.not_delivered = Some(NotDelivered {
        reason: reason.to_owned(),
    });
}

/// Keep the error class each permanent refusal already used. An unreadable attachment
/// is a hand-over failure; retain its code as the cause rather than blaming the provider.
/// `detail` is the host's own words for the refusal, when it gave any: a managed-policy
/// refusal's message names the setting that refused, as it did before the refusal was
/// recorded on the delivery.
pub fn permanent_handover_error(
    code: &str,
    detail: Option<&str>,
) -> cortexkit_role_llm_runner::run::RunError {
    use cortexkit_role_llm_runner::{
        errors::{provider_codes, run_error_classes},
        run::RunError,
    };
    match code {
        "host_configuration_invalid" | "host_version_unsupported" => RunError::new(
            run_error_classes::HOST_RELAUNCH_FAILED,
            "the session host could not be started",
            provider_codes::PROVIDER_ERROR,
        )
        .with_cause(code),
        thalamus_harness::ledger::ATTACHMENT_UNREADABLE => RunError::new(
            run_error_classes::HANDOVER_FAILED,
            "a stored attachment could not be read",
            provider_codes::PROVIDER_ERROR,
        )
        .with_cause(code),
        "host_policy_refused" => RunError::new(
            "runner",
            detail.unwrap_or("the host's policy refused the prompt"),
            code,
        )
        .with_reason(code),
        _ => RunError::new("provider", "the prompt could not be handed over", code),
    }
}

/// Only these durable pre-forward refusals prove that changing the host or prompt is
/// necessary. Unknown codes keep their existing receipt and error interpretation.
pub(super) fn host_refused_error(
    code: &str,
    detail: Option<&str>,
) -> Option<cortexkit_role_llm_runner::run::RunError> {
    use cortexkit_role_llm_runner::{
        errors::{causes, provider_codes, run_error_classes},
        run::RunError,
    };
    let message = match code {
        causes::ATTACHMENT_UNREADABLE => "a stored attachment could not be read",
        causes::HOST_CONFIGURATION_INVALID | causes::HOST_VERSION_UNSUPPORTED => {
            "the session host could not be started"
        }
        causes::HOST_POLICY_REFUSED => detail.unwrap_or("the host's policy refused the prompt"),
        _ => return None,
    };
    let provider_code = if code == causes::HOST_POLICY_REFUSED {
        provider_codes::HOST_POLICY_REFUSED
    } else {
        provider_codes::PROVIDER_ERROR
    };
    Some(RunError::new(run_error_classes::HOST_REFUSED, message, provider_code).with_cause(code))
}

/// The error code of a run whose prompt the host's own turn took and ended without asking
/// the model ([`unsent_ending`]).
pub const PROMPT_NOT_SENT: &str = "prompt_not_sent";

/// A pending run ends with this state and error when its host reports a turn ending
/// without a confirmed landing (`Host::ended_unsent`). If the host completed the prompt
/// without a model step, the run ends `error` of class `permanent` rather than `completed`
/// with no final message. A turn that failed ends with its own error, including when its
/// journal cannot be read; a stopped turn ends `interrupted` as a started run's turn would.
pub(super) fn unsent_ending(
    ending: host::TurnEnding,
) -> (
    &'static str,
    Option<cortexkit_role_llm_runner::run::RunError>,
) {
    use cortexkit_role_llm_runner::run::{states, RunError};
    match ending {
        host::TurnEnding::Completed => (
            states::ERROR,
            Some(RunError::new(
                "permanent",
                "the host ended the turn without sending the prompt to the model",
                PROMPT_NOT_SENT,
            )),
        ),
        host::TurnEnding::Failed(error) => (states::ERROR, Some(*error)),
        host::TurnEnding::Interrupted | host::TurnEnding::HostExited => (states::INTERRUPTED, None),
    }
}
